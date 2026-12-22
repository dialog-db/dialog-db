//! A stored rule's source map: written beside the rule where it is
//! installed, read back only to say a refusal in the names its author
//! wrote, withdrawn with the rule, and never a reason a rule or a read
//! fails.
//!
//! - A map holds the head layer variable of a deduction, the one name a
//!   refusal prints. A commit refuses such a deduction, so no rule a
//!   commit installs stores a map: the commit's refusal reads the map it
//!   would write, a laid rule's reads the map it writes into the query's
//!   overlay as an ordinary fact, and a stored map is a peer's, arriving
//!   as a peer's data does. Two spellings of one rule are one
//!   `rule:` entity holding two values, and a refusal is said by the
//!   smallest's names.
//! - A rule with no map (decoded from its body, as an earlier release or
//!   a Rust caller holding only the body installs it) is said in its
//!   stored names, `?~1`. A rule naming no head layer variable writes no
//!   map.
//! - A map that does not decode, or names a variable the body lacks,
//!   arriving as a peer's data does, leaves the replica opening, the
//!   rule running and every other read as it was, and is reported under
//!   `dialog.source/invalid`.
//! - A branch holding maps dispatches and answers as the same branch
//!   without them.
//! - Retracting the rule, by its statement or by its body alone,
//!   withdraws its map; a `dialog.source/names` fact a local commit
//!   asserts is refused, beside a rule's body or not.
//! - A map is read against each body its entity holds: one good for any
//!   of them is neither passed over nor reported.
//! - A placed deduction written into a channel lands (a channel runs no
//!   rule); a map written into a session layer is refused.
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
use dialog_query::rule::InduceDescriptor;
use dialog_query::rule::source::{Name, SourceMap, SourceMapError, body_variables, names_attr};
use dialog_query::rule::statement::{RuleFact, source_attr};
use dialog_query::{DeductiveRule, EvaluationError, InductiveRule, Parameters, Term};
use futures_util::TryStreamExt as _;
use std::result::Result as StdResult;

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

/// An effect writing about two entities at once: `doc/seen` of a document
/// and of the one it links to, each the document's title. Its head is
/// about no one entity, so its stored body names none `this`.
fn shared_title() -> Result<InductiveRule> {
    let seen = |of: &str| {
        serde_json::json!({
            "attribute": { "the": "doc/seen", "as": "text:", "cardinality": "many" },
            "of": var(of),
            "is": var("title")
        })
    };
    let descriptor: InduceDescriptor = serde_json::from_value(serde_json::json!({
        "induce": { "assert": [seen("document"), seen("linked")] },
        "when": [{
            "assert": { "with": {
                "title": { "the": "doc/title", "as": "text:" },
                "link": { "the": "doc/link", "as": "entity:" }
            } },
            "where": {
                "this": var("document"),
                "title": var("title"),
                "link": var("linked")
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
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

/// A placed deduction brings its map with it: a commit writing it is
/// refused naming its layer as written, `?layer`, from the map the commit
/// would write beside it, and stores no map; laid over a query, the map
/// is an ordinary fact of the overlay; the same rule with no map names
/// its layer as stored, `?~1`.
async fn written_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let placed = placed("layer", "text")?;
    let map = placed.source_map().expect("a placed deduction has a map");
    assert_eq!(
        map.names()
            .iter()
            .map(|name| name.written.as_str())
            .collect::<Vec<_>>(),
        vec!["layer"],
        "the map holds the layer variable alone: {map:?}"
    );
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
    // Laid over a query, the map is an ordinary fact of the overlay,
    // beside the rule's body.
    let laid = branch.query().with(&placed);
    let laid_maps: Vec<_> = laid
        .changes()
        .iter()
        .filter(|(_, the, _)| the.as_str().starts_with("dialog.source/"))
        .map(|(of, the, change)| (of.clone(), the.to_string(), change.value().clone()))
        .collect();
    assert_eq!(
        laid_maps,
        vec![(
            placed.this(),
            "dialog.source/names".to_string(),
            map.encode()
        )],
        "a laid rule writes its map into the overlay"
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
async fn it_stores_no_map_and_says_a_refusal_as_written_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    written_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_no_map_and_says_a_refusal_as_written_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    written_scenario(&session, &peer).await
}

/// Two peers writing one placed deduction under different names store
/// one `rule:` entity holding two maps, and it is reported, under
/// `dialog.rule/error` and `dialog.rule/invalid` alike, in the names of
/// the smallest map, whichever arrived first.
async fn two_spellings_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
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
/// under `dialog.source/invalid`; a refusal of a placed rule a peer
/// stored with its map and a corrupt one beside it is said by its map.
async fn corrupt_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (repo, branch) = seeded_in(operator, peer).await?;
    let rule = tag("heading")?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let titles = answers(&branch, operator, "doc/title").await?;
    let tags = answers(&branch, operator, "doc/tag").await?;
    let entity = rule.this();

    // Names that are no map, on the rule that derives `doc/tag`, as a peer
    // may write them.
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
    // And a placed rule a peer stored with its map, and a corrupt one
    // beside it.
    let placed = placed("layer", "text")?;
    let mut changes = facts_of(&placed);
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
        assert_eq!(tags.len(), 2, "the rule derives a tag of each document");
        assert_eq!(
            answers(branch, operator, "doc/tag").await?,
            tags,
            "a corrupt map stops no rule deriving: the rule answers as before"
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
            matches!(errors.as_slice(), [(of, why)] if *of == placed.this() && why.contains("?layer")),
            "a refusal is said by the stored map that reads, the corrupt one passed over: \
             {errors:?}"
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
    let (rule, effect, marking) = (tag("heading")?, seen()?, placed("layer", "text")?);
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
                (&unmapped(&marking)?).assert(&mut changes);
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
        let errors = reported(&branch, operator, "dialog.rule/error").await?;
        assert!(
            matches!(errors.as_slice(), [(of, _)] if *of == marking.this()),
            "the placed rule alone is set aside, mapped or not: {errors:?}"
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

/// Retracting a rule withdraws its map in the same commit: by the rule's
/// statement, and by its body alone, as a `(retract rule:…)` withdraws it
/// fact by fact. The rule and its maps are a peer's, as every stored map
/// is. A map another spelling of the rule wrote goes with the rule too. A
/// `dialog.source/*` fact an application writes by hand is refused, and
/// writes nothing.
async fn retract_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = placed("layer", "text")?;
    let entity = rule.this();

    let branch = seeded(operator, peer).await?;
    arrive(&branch, operator, facts_of(&rule)).await?;
    branch.refresh(operator).await?;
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
    let other = placed("place", "text")?;
    let mut both = facts_of(&rule);
    (&other).assert(&mut both);
    arrive(&branch, operator, both).await?;
    branch.refresh(operator).await?;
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

/// A `dialog.source/names` fact a local commit asserts is refused, since
/// no rule a commit installs carries one: a hand-made `RuleFact` of junk
/// on any entity, a well-formed `RuleFact` map naming the rule's own
/// `this` beside its body in the same commit (the reviewer's probe), and
/// a batch recording a well-formed map on a rule the branch holds. Each
/// is `CommitError::Fact(ReservedRelation)`, and nothing is written.
async fn hand_written_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let rule = tag("heading")?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let refused = |committed: &StdResult<crate::Revision, CommitError>| {
        matches!(
            committed,
            Err(CommitError::Fact(DialogCorpusError::ReservedRelation(the)))
                if the.starts_with("dialog.source/names")
        )
    };

    let before = branch.revision();
    let committed = branch
        .transaction()
        .assert(RuleFact {
            the: names_attr(),
            of: "user:alice".parse()?,
            is: Value::String("junk".into()),
        })
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(refused(&committed), "a RuleFact of junk: {committed:?}");
    assert_eq!(branch.revision(), before, "nothing is written");

    // A well-formed map, naming a variable the body holds, written by
    // hand beside the rule's body in the same commit.
    let forged = SourceMap::new([Name {
        stored: "this".into(),
        written: "evil".into(),
    }])?;
    let committed = branch
        .transaction()
        .assert(&rule)
        .assert(RuleFact {
            the: names_attr(),
            of: rule.this(),
            is: forged.encode(),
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
        "a well-formed map beside its rule: {committed:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");
    assert!(maps(&branch, operator, &rule.this()).await?.is_empty());

    let map = placed("layer", "text")?.source_map().expect("a map");
    let mut recorded = Changes::new();
    recorded.record(
        names_attr(),
        rule.this(),
        map.encode(),
        dialog_corpus::Cardinality::Many,
    );
    let committed = branch
        .transaction()
        .assert(recorded)
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(refused(&committed), "a recorded map: {committed:?}");
    assert_eq!(branch.revision(), before, "nothing is written");
    assert!(
        stored(&branch, operator, "dialog.source/names")
            .await?
            .is_empty()
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_hand_written_map_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    hand_written_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_hand_written_map_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    hand_written_scenario(&session, &peer).await
}

/// A placed deduction a peer stored under its own spelling, `?aaa`, and
/// a caller lays under theirs, `?layer`: the caller's refusal names their
/// own spelling, as a commit's does, and the branch's report names the
/// peer's.
async fn caller_spelling_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let (stored_rule, laid) = (placed("aaa", "text")?, placed("layer", "text")?);
    assert_eq!(stored_rule.this(), laid.this());
    arrive(&branch, operator, facts_of(&stored_rule)).await?;
    branch.refresh(operator).await?;
    let errors = reported(&branch, operator, "dialog.rule/error").await?;
    assert!(
        matches!(errors.as_slice(), [(_, why)] if why.contains("?aaa")),
        "{errors:?}"
    );
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let read = branch
        .query()
        .with(&laid)
        .select(ConceptQuery {
            predicate: laid.conclusion().clone(),
            terms,
        })
        .perform(operator)
        .try_vec()
        .await;
    assert!(
        matches!(
            &read,
            Err(EvaluationError::RefusedRule { reason, .. })
                if reason.contains("?layer") && !reason.contains("?aaa")
        ),
        "the caller's spelling: {read:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_says_a_laid_refusal_in_the_callers_spelling_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    caller_spelling_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_says_a_laid_refusal_in_the_callers_spelling_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    caller_spelling_scenario(&session, &peer).await
}

/// Two spellings of one rule laid over a subscription are one
/// subscription: names never enter its identity.
async fn subscription_identity_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let (one, two) = (placed("layer", "text")?, placed("place", "text")?);
    assert_ne!(one.source_map(), two.source_map(), "two spellings");
    let identity = |rule: &DeductiveRule| -> Result<_> {
        Ok(branch
            .subscribe(query_of("doc/title")?)
            .with(rule)
            .identity())
    };
    let (first, second) = (identity(&one)?, identity(&two)?);
    assert!(first.is_some());
    assert_eq!(first, second, "one subscription");
    Ok(())
}

#[dialog_common::test]
async fn it_names_one_subscription_for_two_spellings_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    subscription_identity_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_names_one_subscription_for_two_spellings_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    subscription_identity_scenario(&session, &peer).await
}

/// A map on an entity that holds no body that reads is reported,
/// `orphaned`: one a peer wrote beside no rule, and one left where a
/// peer's commit withdrew the rule's body and left an undecodable body
/// beside it, which the commit keeps the maps for (what that body needs
/// is not known).
async fn orphaned_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let rule = placed("layer", "text")?;
    let map = rule.source_map().expect("a map").encode();
    let alone: Entity = "rule:alone".parse()?;
    let mut changes = facts_of(&rule);
    changes.associate(
        "dialog.source/names".parse()?,
        alone.clone(),
        map.clone(),
        dialog_corpus::Cardinality::Many,
    );
    changes.associate(
        "dialog.rule/source".parse()?,
        rule.this(),
        Value::Bytes(vec![0xff, 0x00]),
        dialog_corpus::Cardinality::Many,
    );
    arrive(&branch, operator, changes).await?;
    branch.refresh(operator).await?;
    branch
        .transaction()
        .retract(RuleFact {
            the: source_attr(),
            of: rule.this(),
            is: Value::Bytes(rule.encode()),
        })
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        maps(&branch, operator, &rule.this()).await?,
        vec![map],
        "an undecodable body is left: the map stays"
    );
    let invalid = reported(&branch, operator, "dialog.source/invalid").await?;
    for of in [&alone, &rule.this()] {
        assert!(
            invalid
                .iter()
                .any(|(at, why)| at == of && why.starts_with("orphaned:")),
            "{of}: {invalid:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reports_a_map_beside_no_body_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    orphaned_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reports_a_map_beside_no_body_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    orphaned_scenario(&session, &peer).await
}

/// Each map is read against every body its entity holds, not the first:
/// a peer's entity holding a placed deduction's body beside a body
/// writing about two entities, and two maps, each reading against one of
/// the bodies alone. A head about one entity names it `this` in its
/// stored body, and a head about two names every variable `~N`, so a map
/// naming `this` reads against the first alone, and one naming `~2`
/// against the second. Whichever body is held first, one of the maps
/// does not read against it, and neither is reported under
/// `dialog.source/invalid`. A refusal of the deduction laid over the
/// branch is said by the laid map, `?place`, read against the body it
/// describes.
async fn two_bodies_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let rule = placed("layer", "text")?;
    let other_body = shared_title()?.encode();
    let placed_variables = body_variables(&rule.encode()).expect("the placed body decodes");
    let other_variables = body_variables(&other_body).expect("the other body decodes");

    let mut names = rule.source_map().expect("a map").names().to_vec();
    names.push(Name {
        stored: "this".into(),
        written: "document".into(),
    });
    let of_placed = SourceMap::new(names)?;
    let of_other = SourceMap::new([Name {
        stored: "~2".into(),
        written: "title".into(),
    }])?;
    for (map, fits, not) in [
        (&of_placed, &placed_variables, &other_variables),
        (&of_other, &other_variables, &placed_variables),
    ] {
        assert_eq!(map.check(fits), Ok(()), "{map:?} against its own body");
        assert!(
            matches!(map.check(not), Err(SourceMapError::Unknown { .. })),
            "{map:?} against the other body, {not:?}"
        );
    }

    let mut changes = facts_of(&unmapped(&rule)?);
    changes.associate(
        source_attr(),
        rule.this(),
        Value::Bytes(other_body),
        dialog_corpus::Cardinality::Many,
    );
    for map in [&of_placed, &of_other] {
        changes.associate(
            names_attr(),
            rule.this(),
            map.encode(),
            dialog_corpus::Cardinality::Many,
        );
    }
    arrive(&branch, operator, changes).await?;
    branch.refresh(operator).await?;
    let bodies = stored(&branch, operator, "dialog.rule/source").await?;
    assert_eq!(
        bodies.iter().filter(|fact| fact.of == rule.this()).count(),
        2,
        "both bodies are held"
    );
    let mut expected = vec![of_placed.encode(), of_other.encode()];
    expected.sort_by(order);
    assert_eq!(
        maps(&branch, operator, &rule.this()).await?,
        expected,
        "both of the peer's maps are held"
    );
    let invalid = reported(&branch, operator, "dialog.source/invalid").await?;
    assert_eq!(
        invalid,
        vec![],
        "a map good for one of two bodies is not reported"
    );
    // Laid under another spelling over the same entity, the refusal is
    // said by the laid map, read against the body it describes.
    let laid = placed("place", "text")?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let read = branch
        .query()
        .with(&laid)
        .select(ConceptQuery {
            predicate: laid.conclusion().clone(),
            terms,
        })
        .perform(operator)
        .try_vec()
        .await;
    assert!(
        matches!(
            &read,
            Err(EvaluationError::RefusedRule { reason, .. }) if reason.contains("?place")
        ),
        "the refusal is said by the laid map: {read:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_map_against_each_body_its_entity_holds_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    two_bodies_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_map_against_each_body_its_entity_holds_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    two_bodies_scenario(&session, &peer).await
}

/// Through a stack, a commit's layered writes: a placed deduction written
/// into a channel lands, its map carried as the channel's data for one
/// tick (a channel runs no rule, so its refusal does not apply); a
/// hand-made map written into a session layer, as a `RuleFact` and as a
/// batch recording one, is refused with `ReservedRelation`, and nothing
/// is written there or to the branch.
async fn layered_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let stack = branch.stack().perform(operator).await?;
    let rule = placed("layer", "text")?;
    let map = rule.source_map().expect("a map");
    let mail: Entity = "channel:mail".parse()?;
    let committed = stack
        .transaction()
        .assert(rule.clone().at(mail))
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        committed.is_ok(),
        "a deduction written into a channel lands: {committed:?}"
    );

    let tab: Entity = "session:tab".parse()?;
    let head = branch.revision();
    let held_in_tab = || {
        stack
            .layer(&tab)
            .and_then(|layer| layer.ephemeral().cloned())
            .map(|layer| layer.scan(&Selector::new().the(names_attr())))
            .unwrap_or_default()
    };
    fn refused<T>(committed: &StdResult<T, CommitError>) -> bool {
        matches!(
            committed,
            Err(CommitError::Fact(DialogCorpusError::ReservedRelation(the)))
                if the.starts_with("dialog.source/names")
        )
    }
    let committed = stack
        .transaction()
        .assert(
            RuleFact {
                the: names_attr(),
                of: rule.this(),
                is: map.encode(),
            }
            .at(tab.clone()),
        )
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        refused(&committed),
        "a RuleFact into a layer: {committed:?}"
    );
    assert!(
        held_in_tab().is_empty(),
        "nothing is written into the layer"
    );

    let mut recorded = Changes::new();
    recorded.record_in(
        tab.clone(),
        names_attr(),
        rule.this(),
        map.encode(),
        dialog_corpus::Cardinality::Many,
    );
    let committed = stack
        .transaction()
        .assert(recorded)
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        refused(&committed),
        "a recorded map into a layer: {committed:?}"
    );
    assert!(
        held_in_tab().is_empty(),
        "nothing is written into the layer"
    );
    branch.refresh(operator).await?;
    assert_eq!(branch.revision(), head, "nothing is written to the branch");
    Ok(())
}

#[dialog_common::test]
async fn it_lands_a_channel_rule_and_refuses_a_layered_map_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    layered_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lands_a_channel_rule_and_refuses_a_layered_map_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    layered_scenario(&session, &peer).await
}
