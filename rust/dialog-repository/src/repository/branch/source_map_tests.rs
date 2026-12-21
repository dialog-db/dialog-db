//! A stored rule's source map: written beside the rule where it is
//! installed, read back only to say a refusal in the names its author
//! wrote, withdrawn with the rule, and never a reason a rule or a read
//! fails.
//!
//! - A rule committed through the API writes its map on its own entity,
//!   one `dialog.source/names` value; two spellings of one rule are one
//!   `rule:` entity holding two values, and a refusal is said by the
//!   smallest's names. A rule laid over a query writes no map into the
//!   query's overlay, and its refusal is said as written all the same.
//! - A rule with no map (decoded from its body, as an earlier release or
//!   a Rust caller holding only the body installs it) is said in its
//!   stored names, `?~1`. A map holds a rule's layer variables alone: a
//!   rule naming none writes no map.
//! - A map that does not decode, or names a variable the body lacks,
//!   arriving as a peer's data does, leaves the replica opening, the
//!   rule running and every other read as it was, and is reported under
//!   `dialog.source/invalid`.
//! - A branch holding maps dispatches and answers as the same branch
//!   without them.
//! - Retracting the rule, by its statement or by its body alone,
//!   withdraws its map; a hand-written `dialog.source/*` fact is refused.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::{
    Changes, DialogCorpusError, Entity, Fact, Selector, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::source::{Name, SourceMap, SourceMapError};
use dialog_query::rule::statement::{RuleFact, source_attr};
use dialog_query::{DeductiveRule, InductiveRule, Parameters, Term};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source::{map_values, order, read_map};
use crate::{Branch, CommitError, RuleError};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn var(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

/// `mail/body` deduced from `doc/title`, its head in the layer `doc/layer`
/// binds, written with `layer` for that variable and `text` for the
/// title.
fn placed(layer: &str, text: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": "mail/body", "as": "text:", "in": var(layer) } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": { "this": var("this"), "title": var(text) }
        }, {
            "assert": { "with": { "layer": { "the": "doc/layer", "as": "entity:" } } },
            "where": { "this": var("this"), "layer": var(layer) }
        }]
    }))?)
}

/// `doc/tag` deduced from `doc/title`, with `name` for the title.
fn tag(name: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "tag": { "the": "doc/tag", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": { "this": var("subject"), "title": var(name) }
        }, {
            "assert": "==",
            "where": { "this": var(name), "is": var("tag") }
        }, {
            "assert": "==",
            "where": { "this": var("subject"), "is": var("this") }
        }]
    }))?)
}

/// An effect asserting `doc/seen` of each titled document.
fn seen() -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": { "the": "doc/seen", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": { "this": var("this"), "title": var("seen") }
        }]
    }))?)
}

/// An effect asserting `mail/body` of each titled document into the
/// layer its `doc/layer` names, written with `layer` for that variable:
/// a rule a commit installs whose map holds a name, its layer variable.
fn mark(layer: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "text": { "the": "mail/body", "as": "text:", "in": var(layer) } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": { "this": var("this"), "title": var("text") }
        }, {
            "assert": { "with": { "layer": { "the": "doc/layer", "as": "entity:" } } },
            "where": { "this": var("this"), "layer": var(layer) }
        }]
    }))?)
}

/// `rule` as decoded from its stored body: the same rule and identity,
/// with no source map, as an earlier release stored it.
fn unmapped(rule: &DeductiveRule) -> Result<DeductiveRule> {
    DeductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)
}

/// [`unmapped`] of an inductive rule.
fn unmapped_effect(rule: &InductiveRule) -> Result<InductiveRule> {
    InductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)
}

/// The query of a single-field concept `the`, its field as `value`.
fn query_of(the: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({ "with": {
            "value": { "the": the, "as": "text:" }
        }}))?,
        terms,
    })
}

/// What `branch` answers of the text concept `the`, by entity.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<(Entity, String)>> {
    let rows = branch
        .query()
        .select(query_of(the)?)
        .perform(operator)
        .try_vec()
        .await?;
    let mut found: Vec<(Entity, String)> = rows
        .iter()
        .filter_map(|row| match row.source().value_of("value")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect();
    found.sort();
    found.dedup();
    Ok(found)
}

/// Every stored fact of `the`.
async fn stored<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<Fact>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the(the.parse()?))
        .to_owned()
        .perform(operator)
        .await?
        .try_collect()
        .await?;
    Ok(facts)
}

/// The maps `branch` stores on `rule`: its `dialog.source/names`
/// values, in the order a pick reads them.
async fn maps<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<Value>> {
    let facts: Vec<Fact> = stored(branch, operator, "dialog.source/names")
        .await?
        .into_iter()
        .filter(|fact| fact.of == *rule)
        .collect();
    Ok(map_values(facts))
}

/// A branch holding two documents' titles, `doc:1`'s in `session:x`.
async fn seeded<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<Branch> {
    Ok(seeded_in(operator, peer).await?.1)
}

/// [`seeded`], with the repository it is a branch of.
async fn seeded_in<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(crate::Repository<dialog_credentials::Credential>, Branch)> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of("doc:1".parse::<Entity>()?)
                .is("hello".to_owned()),
        )
        .assert(
            dialog_query::the!("doc/title")
                .of("doc:2".parse::<Entity>()?)
                .is("world".to_owned()),
        )
        .assert(
            dialog_query::the!("doc/layer")
                .of("doc:1".parse::<Entity>()?)
                .is("session:x".parse::<Entity>()?),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok((repo, branch))
}

/// `rule`'s facts, as a peer's commit carries them.
fn facts_of(rule: impl dialog_corpus::Statement) -> Changes {
    let mut changes = Changes::new();
    rule.assert(&mut changes);
    changes
}

/// What `branch` reports under the text attribute `the`, by entity: every
/// value of each, as a report holds one row per thing it reports.
async fn reported<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<(Entity, String)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let query = ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({ "with": {
            "value": { "the": the, "as": "text:", "cardinality": "many" }
        }}))?,
        terms,
    };
    let rows = branch
        .query()
        .select(query)
        .perform(operator)
        .try_vec()
        .await?;
    let mut found: Vec<(Entity, String)> = rows
        .iter()
        .filter_map(|row| match row.source().value_of("value")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect();
    found.sort();
    found.dedup();
    Ok(found)
}

/// A rule committed through the API writes its map beside it; one with
/// no map writes none. A placed deduction with a map is refused naming
/// its layer as written, `?layer`; the same rule with no map names it
/// as stored, `?~1`.
async fn written_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let rule = mark("layer")?;
    let map = rule
        .source_map()
        .expect("a rule naming a layer variable has a map");
    assert_eq!(
        map.names()
            .iter()
            .map(|name| name.written.as_str())
            .collect::<Vec<_>>(),
        vec!["layer"],
        "the map holds the layer variable alone: {map:?}"
    );
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        maps(&branch, operator, &rule.this()).await?,
        vec![map.encode()],
        "one map, beside the rule"
    );

    let placed = placed("layer", "text")?;
    let committed = branch
        .transaction()
        .assert(&placed)
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        matches!(
            &committed,
            Err(CommitError::InvalidRule { reason: RuleError::Placed { layer }, .. })
                if layer == "?layer"
        ),
        "{committed:?}"
    );
    // Laid over a query, the map is kept beside the overlay, not in it.
    let laid = branch.query().with(&placed);
    assert!(
        laid.changes()
            .iter()
            .all(|(_, the, _)| !the.as_str().starts_with("dialog.source/")),
        "a laid rule writes no map into the overlay"
    );
    let bare = unmapped(&placed)?;
    assert!(bare.source_map().is_none(), "a decoded rule has no map");
    assert_eq!(bare.this(), placed.this(), "the map is no part of the rule");
    let committed = branch
        .transaction()
        .assert(&bare)
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        matches!(
            &committed,
            Err(CommitError::InvalidRule { reason: RuleError::Placed { layer }, .. })
                if layer == "?~1"
        ),
        "a rule with no map is said in its stored names: {committed:?}"
    );
    assert!(maps(&branch, operator, &placed.this()).await?.is_empty());
    Ok(())
}

#[dialog_common::test]
async fn it_writes_a_map_beside_a_rule_and_says_a_refusal_by_it_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    written_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_a_map_beside_a_rule_and_says_a_refusal_by_it_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    written_scenario(&session, &peer).await
}

/// Two documents writing one rule under different names write one
/// `rule:` entity and two maps. A placed deduction two peers stored so is
/// reported, under `dialog.rule/error` and `dialog.rule/invalid` alike,
/// in the names of the smallest map, whichever arrived first.
async fn two_spellings_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (one, two) = (mark("layer")?, mark("place")?);
    assert_eq!(one.this(), two.this(), "one rule");
    let branch = seeded(operator, peer).await?;
    branch
        .transaction()
        .assert(&one)
        .assert(&two)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let rule = one.this();
    let mut expected = vec![
        one.source_map().expect("a map").encode(),
        two.source_map().expect("a map").encode(),
    ];
    expected.sort_by(order);
    assert_ne!(expected[0], expected[1], "two maps");
    assert_eq!(maps(&branch, operator, &rule).await?, expected);

    for written in [["layer", "place"], ["place", "layer"]] {
        let branch = seeded(operator, peer).await?;
        let rules = [placed(written[0], "text")?, placed(written[1], "text")?];
        let entity = rules[0].this();
        assert_eq!(entity, rules[1].this());
        // The smallest map's names.
        let smallest = rules
            .iter()
            .map(|rule| rule.source_map().expect("a map"))
            .min_by(|a, b| order(&a.encode(), &b.encode()))
            .expect("two maps");
        let said = format!("?{}", smallest.written("~1").expect("the layer is ~1"));
        // A commit refuses a placed deduction: each arrives as a peer's.
        for rule in &rules {
            arrive(&branch, operator, facts_of(rule)).await?;
        }
        branch.refresh(operator).await?;
        assert_eq!(maps(&branch, operator, &entity).await?.len(), 2);
        let errors = reported(&branch, operator, "dialog.rule/error").await?;
        assert_eq!(
            errors,
            vec![(
                entity.clone(),
                format!(
                    "placed: the rule concludes a fact in {said}, and a deduced fact is in no layer"
                )
            )],
            "{written:?}"
        );
        let invalid = reported(&branch, operator, "dialog.rule/invalid").await?;
        assert!(
            matches!(invalid.as_slice(), [(of, reason)] if *of == entity && reason.contains(&said)),
            "{written:?}: {invalid:?}"
        );
        assert!(
            reported(&branch, operator, "dialog.source/invalid")
                .await?
                .is_empty(),
            "neither map is invalid"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_one_rule_and_two_maps_for_two_spellings_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    two_spellings_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_one_rule_and_two_maps_for_two_spellings_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    two_spellings_scenario(&session, &peer).await
}

/// Maps a peer wrote that this release does not read: one whose names
/// are no list, and one naming a variable its rule does not hold, each
/// arriving as a peer's data does. The replica opens again, the rule
/// answers, every other read is as it was, and both maps are reported
/// under `dialog.source/invalid`; a refusal of a placed rule beside a
/// corrupt map is said in its stored names.
async fn corrupt_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (repo, branch) = seeded_in(operator, peer).await?;
    let (answering, rule) = (tag("heading")?, mark("layer")?);
    branch
        .transaction()
        .assert(&answering)
        .assert(&rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let titles = answers(&branch, operator, "doc/title").await?;
    let tags = answers(&branch, operator, "doc/tag").await?;
    let entity = rule.this();

    // Names that are no map, on the rule, as a peer may write them.
    let undecodable = Value::String("layer".into());
    // A map naming `~9`, which the rule does not hold.
    let unknown = SourceMap::new([Name {
        stored: "~9".into(),
        written: "ghost".into(),
    }])?;
    let mut foreign = Changes::new();
    for is in [undecodable.clone(), unknown.encode()] {
        foreign.associate(
            "dialog.source/names".parse()?,
            entity.clone(),
            is,
            dialog_corpus::Cardinality::Many,
        );
    }
    // And a placed rule a peer stored with a corrupt map beside it.
    let placed = placed("layer", "text")?;
    let bare = unmapped(&placed)?;
    let mut changes = facts_of(&bare);
    changes.associate(
        "dialog.source/names".parse()?,
        placed.this(),
        Value::UnsignedInt(7),
        dialog_corpus::Cardinality::Many,
    );
    arrive(&branch, operator, foreign).await?;
    arrive(&branch, operator, changes).await?;
    branch.refresh(operator).await?;

    let reopened = repo.branch("main").open().perform(operator).await?;
    for branch in [&branch, &reopened] {
        assert_eq!(answers(branch, operator, "doc/title").await?, titles);
        assert_eq!(
            answers(branch, operator, "doc/tag").await?,
            tags,
            "the rule answers as before"
        );
        let invalid = reported(branch, operator, "dialog.source/invalid").await?;
        assert_eq!(invalid.len(), 3, "{invalid:?}");
        assert!(
            invalid
                .iter()
                .any(|(of, why)| *of == entity && why.starts_with("undecodable:")),
            "{invalid:?}"
        );
        assert!(
            invalid.iter().any(|(of, why)| *of == entity
                && why.starts_with("unknown:")
                && why.contains("?~9")),
            "{invalid:?}"
        );
        assert!(
            invalid
                .iter()
                .any(|(of, why)| *of == placed.this() && why.starts_with("undecodable:")),
            "{invalid:?}"
        );
        let errors = reported(branch, operator, "dialog.rule/error").await?;
        assert!(
            matches!(errors.as_slice(), [(of, why)] if *of == placed.this() && why.contains("?~1")),
            "a refusal beside a corrupt map is said in stored names: {errors:?}"
        );
    }
    // The corrupt map is reported by its own variant where it is read.
    let held = read_map(&undecodable, None);
    assert!(matches!(held, Err(SourceMapError::Undecodable { .. })));
    Ok(())
}

#[dialog_common::test]
async fn it_passes_over_a_corrupt_map_and_reports_it_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    corrupt_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_passes_over_a_corrupt_map_and_reports_it_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    corrupt_scenario(&session, &peer).await
}

/// A branch whose rules carry maps and the same branch whose rules carry
/// none, as an earlier release stored them, answer alike and dispatch
/// alike: the deduction answers the same rows, the effect fires on the
/// same commit with the same facts, and neither reports a map.
async fn older_format_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (rule, effect, marking) = (tag("heading")?, seen()?, mark("layer")?);
    let mut found = Vec::new();
    for mapped in [true, false] {
        let branch = seeded(operator, peer).await?;
        let changes = match mapped {
            true => {
                let mut changes = facts_of(&rule);
                (&effect).assert(&mut changes);
                (&marking).assert(&mut changes);
                changes
            }
            false => {
                let mut changes = facts_of(&unmapped(&rule)?);
                (&unmapped_effect(&effect)?).assert(&mut changes);
                (&unmapped_effect(&marking)?).assert(&mut changes);
                changes
            }
        };
        arrive(&branch, operator, changes).await?;
        branch.refresh(operator).await?;
        assert_eq!(
            maps(&branch, operator, &rule.this()).await?.len()
                + maps(&branch, operator, &effect.this()).await?.len()
                + maps(&branch, operator, &marking.this()).await?.len(),
            if mapped { 1 } else { 0 },
            "mapped: {mapped}"
        );
        // A write the effect fires on.
        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/title")
                    .of("doc:3".parse::<Entity>()?)
                    .is("again".to_owned()),
            )
            .commit()
            .publish()
            .perform(operator)
            .await?;
        assert!(
            reported(&branch, operator, "dialog.source/invalid")
                .await?
                .is_empty()
        );
        assert!(
            reported(&branch, operator, "dialog.rule/error")
                .await?
                .is_empty()
        );
        found.push((
            answers(&branch, operator, "doc/tag").await?,
            answers(&branch, operator, "doc/seen").await?,
        ));
    }
    assert_eq!(found[0], found[1], "maps change nothing a rule answers");
    assert_eq!(found[0].0.len(), 3, "a tag of each document");
    assert!(!found[0].1.is_empty(), "the effect fired");
    Ok(())
}

#[dialog_common::test]
async fn it_answers_and_dispatches_alike_with_and_without_maps_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    older_format_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_and_dispatches_alike_with_and_without_maps_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    older_format_scenario(&session, &peer).await
}

/// Retracting a rule withdraws its map: by the rule's statement, and by
/// its body alone, as a `(retract rule:…)` withdraws it fact by fact. A
/// map another spelling of the rule wrote goes with the rule too. A
/// `dialog.source/*` fact an application writes by hand is refused, and
/// writes nothing.
async fn retract_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = mark("layer")?;
    let entity = rule.this();

    let branch = seeded(operator, peer).await?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(maps(&branch, operator, &entity).await?.len(), 1);
    branch
        .transaction()
        .retract(&rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert!(maps(&branch, operator, &entity).await?.is_empty());
    assert!(
        stored(&branch, operator, "dialog.source/names")
            .await?
            .is_empty()
    );

    let branch = seeded(operator, peer).await?;
    let other = mark("place")?;
    branch
        .transaction()
        .assert(&rule)
        .assert(&other)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(maps(&branch, operator, &entity).await?.len(), 2);
    branch
        .transaction()
        .retract(RuleFact {
            the: source_attr(),
            of: entity.clone(),
            is: Value::Bytes(rule.encode()),
        })
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert!(
        maps(&branch, operator, &entity).await?.is_empty(),
        "a body withdrawn alone takes every map of its rule"
    );
    assert!(
        stored(&branch, operator, "dialog.source/names")
            .await?
            .is_empty()
    );

    let before = branch.revision();
    let committed = branch
        .transaction()
        .assert({
            let mut written = Changes::new();
            written.associate(
                "dialog.source/names".parse()?,
                entity.clone(),
                rule.source_map().expect("a map").encode(),
                dialog_corpus::Cardinality::Many,
            );
            written
        })
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        matches!(
            &committed,
            Err(CommitError::Fact(DialogCorpusError::ReservedRelation(the)))
                if the.starts_with("dialog.source/names")
        ),
        "{committed:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");
    assert!(
        stored(&branch, operator, "dialog.source/names")
            .await?
            .is_empty()
    );
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_a_map_with_its_rule_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    retract_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_a_map_with_its_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    retract_scenario(&session, &peer).await
}

/// A rule naming no layer variable holds no name a report prints: it has
/// no map, and its install writes no `dialog.source/names` fact, though
/// its names differ from those it is stored under.
async fn unprinted_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = tag("heading")?;
    assert!(rule.source_map().is_none(), "no name a report prints");
    let mut installed = Changes::new();
    (&rule).assert(&mut installed);
    assert!(
        installed
            .iter()
            .all(|(_, the, _)| !the.as_str().starts_with("dialog.source/")),
        "its install writes no map"
    );
    let branch = seeded(operator, peer).await?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert!(
        stored(&branch, operator, "dialog.source/names")
            .await?
            .is_empty()
    );
    assert_eq!(answers(&branch, operator, "doc/tag").await?.len(), 2);
    Ok(())
}

#[dialog_common::test]
async fn it_writes_no_map_for_a_rule_naming_no_layer_variable_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    unprinted_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_no_map_for_a_rule_naming_no_layer_variable_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    unprinted_scenario(&session, &peer).await
}
