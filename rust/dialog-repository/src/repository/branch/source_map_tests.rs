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
//!   stored names, `?0`. A rule naming no head layer variable writes no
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
//! - A map good for any body its entity holds is not reported; a refusal
//!   is said by a map that reads against the body refused and names the
//!   refused variable, and one that does not hides none that does.
//! - A subscription follows the maps as a read does, in the branch and in
//!   a durable layer, and a read says a rule left out by the maps held
//!   then, whatever an earlier read found.
//! - The names of the rules a query leaves out are read once for every
//!   query over the same trees and laid maps, a poll's evaluation of each
//!   entity it touches among them, and one that cannot be read costs the
//!   query no row.
//! - A placed deduction written into a channel lands (a channel runs no
//!   rule), and so does a hand-made map, read by no report; a map written
//!   into a session layer is refused.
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
use dialog_query::rule::source::{
    Mapped, Name, SourceMap, SourceMapError, body_variables, maps_at, names_attr,
};
use dialog_query::rule::statement::{RuleFact, source_attr};
use dialog_query::{
    ConceptConclusion, DeductiveRule, EvaluationError, InductiveRule, Parameters, Term,
};
use futures_util::TryStreamExt as _;
use std::iter::successors;
use std::result::Result as StdResult;
use std::slice;
use std::sync::atomic::Ordering;

use super::syntax_rule_tests::expands;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Failing, Interposing, Under, arrive, test_repo};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::rules::source::{map_values, order};
use crate::{
    Branch, CommitError, Entry, LayerDeclaration, LayerType, QueryLayer, Report, RuleError,
    Subscription,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn var(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

/// `mail/body` deduced from `doc/title`, its head in what `doc/layer`
/// binds, a text and so no layer, written with `layer` for that variable
/// and `text` for the title.
fn placed(layer: &str, text: &str) -> Result<DeductiveRule> {
    placed_from("doc/title", layer, text)
}

/// [`placed`], deduced from the text attribute `the`.
fn placed_from(the: &str, layer: &str, text: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": "mail/body", "as": "text:", "in": var(layer) } } },
        "when": [{
            "assert": { "with": { "title": { "the": the, "as": "text:" } } },
            "where": { "this": var("this"), "title": var(text) }
        }, {
            "assert": { "with": { "layer": { "the": "doc/layer", "as": "text:" } } },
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

/// `rule` as read from its stored body: the same rule and identity, with no
/// source map.
fn unmapped(rule: &DeductiveRule) -> Result<DeductiveRule> {
    Ok(DeductiveRule::read(&rule.encode())?)
}

/// [`unmapped`] of an inductive rule.
fn unmapped_effect(rule: &InductiveRule) -> Result<InductiveRule> {
    Ok(InductiveRule::restore(&rule.stored())?)
}

/// Whether `said` names a variable as a stored body does, `?0`.
fn in_stored_names(said: &str) -> bool {
    let name = said.strip_prefix('?').unwrap_or_default();
    !name.is_empty() && name.bytes().all(|byte| byte.is_ascii_digit())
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

/// The `value` of each of `rows`, by entity, each once.
fn texts(rows: &[ConceptConclusion]) -> Vec<(Entity, String)> {
    let mut found: Vec<(Entity, String)> = rows
        .iter()
        .filter_map(|row| match row.source().value_of("value")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect();
    found.sort();
    found.dedup();
    found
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
    Ok(texts(&rows))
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

/// The maps `branch` stores of `rule`: its `dialog.source/names`
/// values, in the order a pick reads them.
async fn maps<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<Value>> {
    let facts: Vec<Fact> = stored(branch, operator, "dialog.source/names")
        .await?
        .into_iter()
        .filter(|fact| fact.of == maps_at(rule))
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
    reported_by(branch.query(), operator, the).await
}

/// The query of a report `the`: every value of each entity.
fn report_of(the: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({ "with": {
            "value": { "the": the, "as": "text:", "cardinality": "many" }
        }}))?,
        terms,
    })
}

/// [`reported`], of the layers `query` reads.
async fn reported_by<S: PeerSpace>(
    query: QueryLayer<'_>,
    operator: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<(Entity, String)>> {
    let rows = query
        .select(report_of(the)?)
        .perform(operator)
        .try_vec()
        .await?;
    Ok(texts(&rows))
}

/// A placed deduction brings its map with it: a commit writing it is
/// refused naming its layer as written, `?layer`, from the map the commit
/// would write beside it, and stores no map; laid over a query, the map
/// is an ordinary fact of the overlay; the same rule with no map names
/// its layer as stored, `?0`.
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
    // Laid over a query, the map is an ordinary fact of the overlay.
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
            maps_at(&placed.this()),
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
                if layer == "?0"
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
        let said = format!("?{}", smallest.written("0").expect("the layer is 0"));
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
                format!("placed: the rule concludes a fact in {said}, which is no layer")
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
/// are no map, and one naming a variable its rule does not hold, each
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
    // A map naming `9`, which the rule does not hold.
    let unknown = SourceMap::new([Name {
        stored: "9".into(),
        written: "ghost".into(),
    }])?;
    let mut foreign = Changes::new();
    for is in [undecodable.clone(), unknown.encode()] {
        foreign.associate(
            "dialog.source/names".parse()?,
            maps_at(&entity),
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
        maps_at(&placed.this()),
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
                && why.contains("?9")),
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
    let held = SourceMap::decode(&undecodable);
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

/// Maps a later release may write, each arriving as a peer's: one that says
/// other things and no names, on a rule, and one naming variables on a
/// definition whose variables are not known here, a concept and a rule about
/// syntax. None is reported, a refusal is still said by the map beside them
/// that names its variable, the rules answer, and a rule retracted takes
/// its map along. What is no map at all is reported on a concept too.
async fn later_maps_scenario<S: PeerSpace>(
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
    let tags = answers(&branch, operator, "doc/tag").await?;
    let placed = placed("layer", "text")?;
    // `{order: [1, 0]}`, in dag-cbor.
    let later = Value::Bytes(b"\xa1\x65order\x82\x01\x00".to_vec());
    let named = map_of(&[("~7", "title")])?;
    let concept: Entity = "concept:later".parse()?;
    let about_syntax = expands("app/later", "app/made")?;
    let mut changes = facts_of(&placed);
    for (of, is) in [
        (rule.this(), &later),
        (placed.this(), &later),
        (concept.clone(), &later),
        (concept.clone(), &named),
        (about_syntax.entity().clone(), &named),
    ] {
        changes.associate(
            names_attr(),
            maps_at(&of),
            is.clone(),
            dialog_corpus::Cardinality::Many,
        );
    }
    about_syntax.assert(&mut changes);
    arrive(&branch, operator, changes).await?;
    branch.refresh(operator).await?;

    let invalid = reported(&branch, operator, "dialog.source/invalid").await?;
    assert!(invalid.is_empty(), "{invalid:?}");
    let errors = reported(&branch, operator, "dialog.rule/error").await?;
    assert!(
        matches!(&errors[..], [(of, why), ..] if *of == placed.this() && why.contains("?layer")),
        "{errors:?}"
    );
    assert_eq!(answers(&branch, operator, "doc/tag").await?, tags);

    arrive(
        &branch,
        operator,
        mapped(&concept, &[Value::String("junk".into())]),
    )
    .await?;
    branch
        .transaction()
        .retract(&rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert!(maps(&branch, operator, &rule.this()).await?.is_empty());
    let invalid = reported(&branch, operator, "dialog.source/invalid").await?;
    assert!(
        matches!(&invalid[..], [(of, why)] if *of == concept && why.starts_with("undecodable:")),
        "{invalid:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_the_maps_of_a_later_release_in_silence_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    later_maps_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_maps_of_a_later_release_in_silence_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    later_maps_scenario(&session, &peer).await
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
            is: rule.stored(),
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
                maps_at(&entity),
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

/// A `dialog.source/names` fact lands with a commit where it describes a
/// rule the same commit writes, and is refused otherwise: a hand-made
/// `RuleFact` of junk on any entity, a map naming a variable the body beside
/// it does not hold, and a batch recording a well-formed map on a rule the
/// branch holds already. Each is `CommitError::Fact(ReservedRelation)`, and
/// nothing is written.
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

    // Beside the rule's body, a map that names no variable of it.
    let beside = |stored: &str| -> Result<RuleFact> {
        let names = [Name {
            stored: stored.into(),
            written: "entry".into(),
        }];
        Ok(RuleFact {
            the: names_attr(),
            of: maps_at(&rule.this()),
            is: SourceMap::new(names)?.encode(),
        })
    };
    let committed = branch
        .transaction()
        .assert(&rule)
        .assert(beside("~99")?)
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(refused(&committed), "a map of no variable: {committed:?}");
    assert_eq!(branch.revision(), before, "nothing is written");
    assert!(maps(&branch, operator, &rule.this()).await?.is_empty());

    let map = placed("layer", "text")?.source_map().expect("a map");
    let mut recorded = Changes::new();
    recorded.record(
        names_attr(),
        maps_at(&rule.this()),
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

    // One that names a variable the body holds is refused where an application
    // writes the fact, and taken as the engine's own.
    let committed = branch
        .transaction()
        .assert(&rule)
        .assert(beside("0")?)
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(refused(&committed), "a map as a fact: {committed:?}");
    assert_eq!(branch.revision(), before, "nothing is written");
    let map = SourceMap::decode(&beside("0")?.is)?;
    branch
        .transaction()
        .assert(&rule)
        .assert(Mapped {
            rule: rule.this(),
            map,
        })
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(maps(&branch, operator, &rule.this()).await?.len(), 1);
    assert!(
        reported(&branch, operator, "dialog.source/invalid")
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
    let stray: Entity = "rule:stray".parse()?;
    let mut changes = facts_of(&rule);
    changes.associate(
        "dialog.source/names".parse()?,
        maps_at(&alone),
        map.clone(),
        dialog_corpus::Cardinality::Many,
    );
    // Where no map of a rule is kept.
    changes.associate(
        names_attr(),
        stray.clone(),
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
            is: rule.stored(),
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
    for of in [&alone, &stray, &rule.this()] {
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
/// a peer's entity holding a placed deduction's definition beside the body
/// an earlier release stored of another rule, and two maps, each reading
/// against one of the bodies alone: a definition names its variables `0`
/// and on, and the earlier body `~0` and on. Whichever body is held first, one of the maps
/// does not read against it, and neither is reported under
/// `dialog.source/invalid`.
///
/// The map of the other body comes first in their order. A refusal of the
/// deduction, laid over the branch with no map of its own, is said by the
/// map that reads against the body refused, `?layer`, never the other
/// body's, `?linked`; laid with its map, by that one, `?place`.
async fn two_bodies_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let rule = placed("layer", "text")?;
    let other_body = Value::Bytes(shared_title()?.encode());
    let placed_variables = body_variables(&rule.stored()).expect("the placed body decodes");
    let other_variables = body_variables(&other_body).expect("the other body decodes");

    let mut names = rule.source_map().expect("a map").names().to_vec();
    names.push(Name {
        stored: "1".into(),
        written: "document".into(),
    });
    let of_placed = SourceMap::new(names)?;
    let of_other = SourceMap::new([Name {
        stored: "~1".into(),
        written: "linked".into(),
    }])?;
    assert!(order(&of_other.encode(), &of_placed.encode()).is_lt());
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
        other_body,
        dialog_corpus::Cardinality::Many,
    );
    for map in [&of_placed, &of_other] {
        changes.associate(
            names_attr(),
            maps_at(&rule.this()),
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
    for (laid, said) in [
        (unmapped(&rule)?, "?layer"),
        (placed("place", "text")?, "?place"),
    ] {
        let read = branch
            .query()
            .with(&laid)
            .select(query_of("mail/body")?)
            .perform(operator)
            .try_vec()
            .await;
        assert!(
            matches!(
                &read,
                Err(EvaluationError::RefusedRule { reason, .. }) if reason.contains(said)
            ),
            "the refusal is said by the map of the body refused, {said}: {read:?}"
        );
    }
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
                of: maps_at(&rule.this()),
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
        maps_at(&rule.this()),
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

/// A map of each (stored, written) pair of `names`.
fn map_of(names: &[(&str, &str)]) -> Result<Value> {
    Ok(SourceMap::new(names.iter().map(|(stored, written)| Name {
        stored: (*stored).into(),
        written: (*written).into(),
    }))?
    .encode())
}

/// `maps` on `rule`, as a peer's commit asserts them.
fn mapped(rule: &Entity, maps: &[Value]) -> Changes {
    let mut changes = Changes::new();
    for map in maps {
        changes.associate(
            names_attr(),
            maps_at(rule),
            map.clone(),
            dialog_corpus::Cardinality::Many,
        );
    }
    changes
}

/// The three reports a map changes.
const REPORTS: [&str; 3] = [
    "dialog.rule/error",
    "dialog.rule/invalid",
    "dialog.source/invalid",
];

/// `maps` on `rule`, as a peer's commit retracts them.
fn unmapping(rule: &Entity, maps: &[Value]) -> Changes {
    let mut changes = Changes::new();
    for map in maps {
        changes.dissociate(names_attr(), maps_at(rule), map.clone());
    }
    changes
}

/// Poll `subscriptions`, one of each of [`REPORTS`], and assert that each
/// holds what `fresh`, a read of the same layers now, answers; the rows
/// each holds, in the reports' order.
async fn followed<'a, S: PeerSpace>(
    subscriptions: &mut [Subscription<ConceptQuery>],
    fresh: impl Fn() -> QueryLayer<'a>,
    operator: &Peer<S, Session>,
) -> Result<Vec<Vec<(Entity, String)>>> {
    let mut held = Vec::new();
    for (subscription, the) in subscriptions.iter_mut().zip(REPORTS) {
        subscription.poll(operator).await?;
        let rows = texts(subscription.results());
        assert_eq!(
            rows,
            reported_by(fresh(), operator, the).await?,
            "{the}: a subscription holds what a read answers"
        );
        held.push(rows);
    }
    Ok(held)
}

/// Whether `rows`, what the three [`REPORTS`] hold, are the one error and
/// the one invalid row of `rule`, each naming its layer `said`.
fn says(rows: &[Vec<(Entity, String)>], rule: &Entity, said: &str) -> bool {
    rows[..2].iter().all(|rows| {
        matches!(rows.as_slice(), [(of, why)] if of == rule && why.contains(&format!("{said},")))
    })
}

/// A subscription to a report a map changes follows the maps: polled
/// before a peer's maps of a placed rule arrive and after, and again once
/// the peer retracts them, it holds what a read answers then. So does one
/// to `dialog.source/invalid` where the body a map describes arrives
/// after it and goes.
async fn followed_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let rule = placed("layer", "text")?;
    let entity = rule.this();
    arrive(&branch, operator, facts_of(&unmapped(&rule)?)).await?;
    branch.refresh(operator).await?;
    let mut subscriptions = Vec::new();
    for the in REPORTS {
        subscriptions.push(branch.subscribe(report_of(the)?));
    }
    let rows = followed(&mut subscriptions, || branch.query(), operator).await?;
    assert!(says(&rows, &entity, "?0"), "no map yet: {rows:?}");
    assert_eq!(rows[2], vec![]);

    let held = [map_of(&[("0", "layer")])?, Value::String("junk".into())];
    arrive(&branch, operator, mapped(&entity, &held)).await?;
    branch.refresh(operator).await?;
    let rows = followed(&mut subscriptions, || branch.query(), operator).await?;
    assert!(says(&rows, &entity, "?layer"), "a map arrived: {rows:?}");
    assert!(
        matches!(rows[2].as_slice(), [(of, why)] if *of == entity && why.starts_with("undecodable:")),
        "a map that does not read arrived: {rows:?}"
    );

    arrive(&branch, operator, unmapping(&entity, &held)).await?;
    branch.refresh(operator).await?;
    let rows = followed(&mut subscriptions, || branch.query(), operator).await?;
    assert!(says(&rows, &entity, "?0"), "the maps went: {rows:?}");
    assert_eq!(rows[2], vec![]);

    // A map whose body comes and goes after it.
    let described = tag("heading")?;
    let of_body = map_of(&[("1", "heading")])?;
    arrive(&branch, operator, mapped(&described.this(), &[of_body])).await?;
    let body = |assert: bool| {
        let mut changes = Changes::new();
        let source = described.stored();
        match assert {
            true => changes.associate(
                source_attr(),
                described.this(),
                source,
                dialog_corpus::Cardinality::Many,
            ),
            false => changes.dissociate(source_attr(), described.this(), source),
        };
        changes
    };
    for held in [None, Some(true), Some(false)] {
        if let Some(assert) = held {
            arrive(&branch, operator, body(assert)).await?;
        }
        branch.refresh(operator).await?;
        let rows = followed(&mut subscriptions, || branch.query(), operator).await?;
        match held {
            Some(true) => assert_eq!(rows[2], vec![], "the body the map describes is held"),
            _ => assert!(
                matches!(rows[2].as_slice(), [(of, why)]
                    if *of == described.this() && why.starts_with("orphaned:")),
                "{held:?}: {rows:?}"
            ),
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_the_maps_from_a_subscription_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    followed_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_the_maps_from_a_subscription_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    followed_scenario(&session, &peer).await
}

/// [`followed_scenario`] through a stack, of the maps in a durable layer:
/// the primary's pointer of `memory:notes` moves from a tree holding a
/// placed rule with no map to one holding its map and one that does not
/// read, and back.
async fn durable_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let notes: Entity = "memory:notes".parse()?;
    let rule = placed("layer", "text")?;
    let entity = rule.this();
    let (repo, branch) = seeded_in(operator, peer).await?;
    let donor = repo.branch("donor").open().perform(operator).await?;
    arrive(&donor, operator, facts_of(&unmapped(&rule)?)).await?;
    donor.refresh(operator).await?;
    let bare = donor.revision().expect("the donor's revision");
    let held = [map_of(&[("0", "layer")])?, Value::String("junk".into())];
    arrive(&donor, operator, mapped(&entity, &held)).await?;
    donor.refresh(operator).await?;
    let with_maps = donor.revision().expect("the donor's revision");

    branch
        .transaction()
        .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let point = |from: Option<&crate::Revision>, to: &crate::Revision| {
        let mut pointer = Changes::new();
        if let Some(from) = from {
            pointer.dissociate(branch_revision_attr(), notes.clone(), revision_entity(from));
            pointer.dissociate(branch_tree_attr(), notes.clone(), tree_value(&from.tree));
        }
        pointer.associate(
            branch_revision_attr(),
            notes.clone(),
            revision_entity(to),
            dialog_corpus::Cardinality::One,
        );
        pointer.associate(
            branch_tree_attr(),
            notes.clone(),
            tree_value(&to.tree),
            dialog_corpus::Cardinality::One,
        );
        pointer
    };
    arrive(&branch, operator, point(None, &bare)).await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let mut subscriptions = Vec::new();
    for the in REPORTS {
        subscriptions.push(stack.subscription(report_of(the)?));
    }
    let rows = followed(&mut subscriptions, || stack.query(), operator).await?;
    assert!(says(&rows, &entity, "?0"), "no map yet: {rows:?}");
    assert_eq!(rows[2], vec![]);

    for (from, to, said, unread) in [
        (&bare, &with_maps, "?layer", 1),
        (&with_maps, &bare, "?0", 0),
    ] {
        arrive(&branch, operator, point(Some(from), to)).await?;
        branch.refresh(operator).await?;
        // A dispatch through the stack reads the layer where it points.
        stack
            .assert(
                dialog_query::the!("doc/note")
                    .of("doc:1".parse::<Entity>()?)
                    .is(said.to_owned()),
            )
            .perform(operator)
            .await?;
        let rows = followed(&mut subscriptions, || stack.query(), operator).await?;
        assert!(says(&rows, &entity, said), "{said}: {rows:?}");
        assert_eq!(rows[2].len(), unread, "{rows:?}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_the_maps_of_a_durable_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    durable_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_the_maps_of_a_durable_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    durable_scenario(&session, &peer).await
}

/// The layers `report` says a rule it left out names, each as it says it.
fn left_out(report: &Report) -> Vec<String> {
    report
        .entries()
        .into_iter()
        .filter_map(|entry| match entry {
            Entry::RuleSkipped {
                reason: RuleError::Placed { layer },
                ..
            } => Some(layer),
            _ => None,
        })
        .collect()
}

/// What a read of `mail/body` through `query` says of the placed rule it
/// leaves out.
async fn read_leaving_out<S: PeerSpace>(
    query: QueryLayer<'_>,
    operator: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let (_, report) = query
        .select(query_of("mail/body")?)
        .perform(operator)
        .try_report()
        .await?;
    Ok(left_out(&report))
}

/// What a read leaving out a peer's placed rule says of it follows the
/// maps held now, though the rule set the read uses is kept, whichever
/// read assembled it: after a commit that changes a map alone, which
/// leaves the rule set kept, and with a map laid over the read, before a
/// read without it and after. A subscription's report says the same.
async fn left_out_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = placed("layer", "text")?;
    let map = rule.source_map().expect("a map").encode();

    let branch = seeded(operator, peer).await?;
    arrive(&branch, operator, facts_of(&rule)).await?;
    branch.refresh(operator).await?;
    let mut subscription = branch.subscribe(query_of("mail/body")?);
    subscription.poll(operator).await?;
    assert_eq!(left_out(subscription.report()), vec!["?layer"]);
    assert_eq!(
        read_leaving_out(branch.query(), operator).await?,
        vec!["?layer"]
    );
    let assembled = branch.rule_cache().assembled();
    branch
        .transaction()
        .retract(RuleFact {
            the: names_attr(),
            of: maps_at(&rule.this()),
            is: map.clone(),
        })
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        read_leaving_out(branch.query(), operator).await?,
        vec!["?0"],
        "the map is retracted"
    );
    subscription.poll(operator).await?;
    assert_eq!(left_out(subscription.report()), vec!["?0"]);
    assert_eq!(
        branch.rule_cache().assembled(),
        assembled,
        "a commit that changes a map alone leaves the rule set kept"
    );

    for laid_first in [true, false] {
        let branch = seeded(operator, peer).await?;
        arrive(&branch, operator, facts_of(&unmapped(&rule)?)).await?;
        branch.refresh(operator).await?;
        for laid in [laid_first, !laid_first, laid_first] {
            let (query, said) = match laid {
                true => (
                    branch
                        .query()
                        .with(mapped(&rule.this(), slice::from_ref(&map))),
                    "?layer",
                ),
                false => (branch.query(), "?0"),
            };
            assert_eq!(
                read_leaving_out(query, operator).await?,
                vec![said],
                "laid first: {laid_first}, laid: {laid}"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_says_a_rule_left_out_by_the_maps_held_now_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    left_out_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_says_a_rule_left_out_by_the_maps_held_now_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    left_out_scenario(&session, &peer).await
}

/// How many placed rules a peer writes in the tests of what naming them
/// costs.
const LEFT_OUT: usize = 6;

/// A branch where a peer wrote [`LEFT_OUT`] placed rules concluding
/// `mail/body`, each with its map, and `documents` documents' own
/// `mail/body`; and the rules' maps.
async fn peered<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    documents: usize,
) -> Result<(Branch, Vec<(Entity, Value)>)> {
    let branch = seeded(operator, peer).await?;
    let mut maps = Vec::new();
    for at in 0..LEFT_OUT {
        let rule = placed_from(&format!("doc/title-{at}"), "layer", "text")?;
        maps.push((rule.this(), rule.source_map().expect("a map").encode()));
        arrive(&branch, operator, facts_of(&rule)).await?;
    }
    branch.refresh(operator).await?;
    write_bodies(&branch, operator, documents, "first").await?;
    Ok((branch, maps))
}

/// Write the `mail/body` of the first `documents` documents: `text`.
async fn write_bodies<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    documents: usize,
    text: &str,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for at in 0..documents {
        transaction = transaction.assert(
            dialog_query::the!("mail/body")
                .of(format!("doc:body-{at}").parse::<Entity>()?)
                .is(text.to_owned()),
        );
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(())
}

/// Naming the rules a query leaves out reads each rule's body and maps
/// once for each state and rule set read, however many queries and
/// entities ask: a second read over the same reads none, and a poll that
/// evaluates each of many touched entities reads what one entity would.
/// What is said again is still followed: a subscription whose first
/// evaluation read no map changes when one goes.
async fn named_once_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    const DOCUMENTS: usize = 20;
    // The body of each rule, and its maps.
    const ONCE: usize = 2 * LEFT_OUT;
    let (branch, maps) = peered(operator, peer, DOCUMENTS).await?;
    let cache = branch.rule_cache();
    let read = || cache.names_read.load(Ordering::Relaxed);
    let every = vec!["?layer"; LEFT_OUT];

    let before = read();
    assert_eq!(read_leaving_out(branch.query(), operator).await?, every);
    assert_eq!(read() - before, ONCE, "the first read");
    for _ in 0..3 {
        assert_eq!(read_leaving_out(branch.query(), operator).await?, every);
    }
    let mut subscription = branch.subscribe(query_of("mail/body")?);
    subscription.poll(operator).await?;
    assert_eq!(left_out(subscription.report()), every);
    assert_eq!(read() - before, ONCE, "a later read over the same");

    write_bodies(&branch, operator, DOCUMENTS, "second").await?;
    let before = read();
    subscription.poll(operator).await?;
    assert_eq!(
        (subscription.recomputes(), subscription.maintenances()),
        (1, 1),
        "each touched entity is evaluated on its own"
    );
    assert_eq!(texts(subscription.results()).len(), DOCUMENTS);
    assert_eq!(left_out(subscription.report()), every);
    // Once for each rule set the poll resolves: the relation's, which
    // finds the entities touched, and the concept's, which evaluates each.
    assert_eq!(
        read() - before,
        2 * ONCE,
        "a poll over {DOCUMENTS} entities"
    );

    let (rule, map) = &maps[0];
    let gone = unmapping(rule, slice::from_ref(map));
    arrive(&branch, operator, gone).await?;
    branch.refresh(operator).await?;
    subscription.poll(operator).await?;
    let said = left_out(subscription.report());
    assert_eq!(said.len(), LEFT_OUT);
    assert_eq!(
        said.iter().filter(|said| in_stored_names(said)).count(),
        1,
        "a map went: {said:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_names_the_rules_left_out_once_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    named_once_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_names_the_rules_left_out_once_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    named_once_scenario(&session, &peer).await
}

/// A head and an older snapshot, read in turn, assemble their rule sets and
/// read the names of the rules left out three times between them (the head's
/// again once it is read again), then no more, whether they hold the same
/// rule facts or not.
async fn read_in_turn_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let every = vec!["?layer"; LEFT_OUT];
    for same in [true, false] {
        let (branch, _) = peered(operator, peer, 1).await?;
        let snapshot = branch.snapshot().expect("a head");
        let mut newer = every.clone();
        if same {
            write_bodies(&branch, operator, 1, "second").await?;
        } else {
            let rule = placed_from("doc/title-newer", "layer", "text")?;
            arrive(&branch, operator, facts_of(&rule)).await?;
            branch.refresh(operator).await?;
            newer.push("?layer");
        }
        let cache = branch.rule_cache();
        let cost = || (cache.assembled(), cache.names_read.load(Ordering::Relaxed));
        let in_turn = async || -> Result<()> {
            assert_eq!(read_leaving_out(branch.query(), operator).await?, newer);
            assert_eq!(read_leaving_out(snapshot.query(), operator).await?, every);
            Ok(())
        };
        in_turn().await?;
        in_turn().await?;
        assert_eq!(cache.assembled(), 3, "same rule facts: {same}");
        let settled = cost();
        for _ in 0..3 {
            in_turn().await?;
        }
        assert_eq!(cost(), settled, "same rule facts: {same}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_head_and_a_snapshot_in_turn_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    read_in_turn_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_head_and_a_snapshot_in_turn_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    read_in_turn_scenario(&session, &peer).await
}

/// A storage failure while a rule's names are read fails no query whose
/// rows need none: the rows are the same, the rule is said in its stored
/// names, and the report says that they could not be read, to a
/// subscription too. Nothing of the failure is kept: once the store
/// answers, the next read says the names as written.
async fn unread_names_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    const DOCUMENTS: usize = 400;
    let (branch, maps) = peered(operator, peer, DOCUMENTS).await?;
    let every = vec!["?layer"; LEFT_OUT];
    // Enough maps of one rule, none of which reads, to fill nodes that
    // hold no rule's body.
    let junk: Vec<Value> = (0..600)
        .map(|at| Value::String(format!("junk {at}")))
        .collect();
    arrive(&branch, operator, mapped(&maps[0].0, &junk)).await?;
    branch.refresh(operator).await?;
    // A map laid over the read that does not read: the stored maps are
    // read for it, as for a read over nothing else.
    let laid = mapped(&maps[0].0, &[Value::String("junk".into())]);
    let query = || branch.query().with(laid.clone());

    // The nodes a read asks for only to name the rules: those asked by
    // the first read over this state and by no later one.
    let naming = Failing::new(operator.clone());
    let (rows, report) = query()
        .select(query_of("mail/body")?)
        .perform(&naming)
        .try_report()
        .await?;
    let rows = texts(&rows);
    assert_eq!(rows.len(), DOCUMENTS);
    assert_eq!(left_out(&report), every);
    let named = Failing::new(operator.clone());
    query()
        .select(query_of("mail/body")?)
        .perform(&named)
        .try_report()
        .await?;
    let nodes: Vec<_> = naming.asked().difference(&named.asked()).cloned().collect();
    assert!(!nodes.is_empty(), "the names lie in nodes no row does");

    // The next head, which holds those nodes still.
    write_bodies(&branch, operator, 1, "second").await?;
    let failing = Failing::new(operator.clone());
    let nodes_failing = nodes.clone().into_iter();
    nodes_failing.for_each(|node| failing.fail(node));
    let mut subscription = branch.subscribe(query_of("mail/body")?);
    subscription.poll(&failing).await?;
    let (answered, report) = branch
        .query()
        .select(query_of("mail/body")?)
        .perform(&failing)
        .try_report()
        .await?;
    assert!(failing.failed() > 0, "a read of the names failed");
    for (rows, report) in [
        (texts(&answered), &report),
        (texts(subscription.results()), subscription.report()),
    ] {
        assert_eq!(rows.len(), DOCUMENTS);
        let said = left_out(report);
        assert_eq!(said.len(), LEFT_OUT, "{said:?}");
        let unread: Vec<Entity> = report
            .entries()
            .into_iter()
            .filter_map(|entry| match entry {
                Entry::NamesUnread { rule, error } if error.contains("the disk failed") => {
                    Some(rule)
                }
                _ => None,
            })
            .collect();
        // The nodes that fail may hold the names of every other rule too, as
        // maps lie side by side.
        assert!(unread.contains(&maps[0].0), "{unread:?}");
        assert_eq!(
            unread.len(),
            said.iter().filter(|said| in_stored_names(said)).count(),
            "a rule is said in its stored names only where they are reported unread"
        );
    }

    // With one node of them lost, the rules whose names lie in it are said in
    // their stored names, and the others as written.
    failing.heal();
    let mut some = false;
    for (at, node) in nodes.into_iter().enumerate() {
        write_bodies(&branch, operator, 1, &format!("{at}-lost")).await?;
        let failing = Failing::new(operator.clone());
        failing.fail(node);
        let reader = branch.query();
        let query = reader.select(query_of("mail/body")?);
        let (rows, report) = query.perform(&failing).try_report().await?;
        assert_eq!(texts(&rows).len(), DOCUMENTS);
        let entries = report.entries();
        let unread = (entries.iter()).filter(|entry| matches!(entry, Entry::NamesUnread { .. }));
        let unread = unread.count();
        let said = left_out(&report);
        let stored = said.iter().filter(|said| in_stored_names(said)).count();
        assert_eq!((said.len(), stored), (LEFT_OUT, unread), "{entries:?}");
        some |= 0 < unread && unread < LEFT_OUT;
    }
    assert!(some, "a node holds the names of some rules and not of all");

    write_bodies(&branch, operator, 1, "healed").await?;
    let (_, report) = branch
        .query()
        .select(query_of("mail/body")?)
        .perform(&failing)
        .try_report()
        .await?;
    assert_eq!(left_out(&report), every);
    assert_eq!(report.entries().len(), LEFT_OUT, "nothing else is reported");
    Ok(())
}

#[dialog_common::test]
async fn it_answers_where_the_names_cannot_be_read_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    unread_names_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_where_the_names_cannot_be_read_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    unread_names_scenario(&session, &peer).await
}

/// Maps of two placed rules put into the live session overlay under one
/// node read of a query, or of a subscription's first poll, and taken out
/// again under a later one, leave nothing behind: the overlay holds what
/// it held before, so a later read, a subscription opened after and the
/// one polled all say the rules in their stored names, whatever the read
/// itself met on its way. A poll meets nothing: it reads the overlay as it
/// stood when the poll began.
async fn restored_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let mut maps = Changes::new();
    let mut gone = Changes::new();
    for at in 0..2 {
        let rule = placed_from(&format!("doc/title-{at}"), "layer", "text")?;
        let map = [rule.source_map().expect("a map").encode()];
        mapped(&rule.this(), &map).assert(&mut maps);
        unmapping(&rule.this(), &map).assert(&mut gone);
        arrive(&branch, operator, facts_of(&unmapped(&rule)?)).await?;
    }
    branch.refresh(operator).await?;
    let stored = read_leaving_out(branch.query(), operator).await?;
    assert!(
        stored.len() == 2 && stored.iter().all(|said| in_stored_names(said)),
        "{stored:?}"
    );

    let env = Interposing::new(operator.clone());
    let mut wrong = Vec::new();
    for polled in [false, true] {
        let mut met = false;
        let mut at = 0;
        // In under each read made, until there is none, and out under
        // the one 1, 2, 4, ... reads later, as far as they go.
        'pairs: loop {
            at += 1;
            for later in successors(Some(1), |later| Some(later * 2)) {
                // A new head, so the names are read again.
                write_bodies(&branch, operator, 1, &format!("{polled} {at} {later}")).await?;
                let (overlay, again) = (branch.overlay().clone(), env.clone());
                let (maps, taken) = (maps.clone(), gone.clone());
                env.under(Under::NodeRead, at, move |_| {
                    Box::pin(async move {
                        overlay.apply(maps).expect("the maps go in");
                        again.under(Under::NodeRead, later, move |_| {
                            Box::pin(async move {
                                overlay.apply(taken).expect("the maps go out");
                            })
                        });
                    })
                });
                let before = branch.overlay().revision();
                let mut subscription = branch.subscribe(query_of("mail/body")?);
                let report = if polled {
                    subscription.poll(&env).await?;
                    subscription.report().clone()
                } else {
                    let (_, report) = branch
                        .query()
                        .select(query_of("mail/body")?)
                        .perform(&env)
                        .try_report()
                        .await?;
                    report
                };
                if branch.overlay().revision() == before {
                    env.disarm();
                    break 'pairs;
                }
                let restored = env.fired();
                env.disarm();
                if !restored {
                    // Under the last read no later one takes them out.
                    branch.overlay().apply(gone.clone())?;
                    break;
                }
                met |= left_out(&report) != stored;
                subscription.poll(operator).await?;
                let mut opened = branch.subscribe(query_of("mail/body")?);
                opened.poll(operator).await?;
                let said = [
                    read_leaving_out(branch.query(), operator).await?,
                    left_out(subscription.report()),
                    left_out(opened.report()),
                ];
                if said.iter().any(|said| *said != stored) {
                    wrong.push((polled, at, later, said));
                }
            }
        }
        // A query reads the overlay as it stands; a poll as it began.
        assert!(at > 2, "reads were made: {polled}, {at}");
        assert_eq!(met, !polled, "a read met the maps: {polled}, {at}");
    }
    assert!(wrong.is_empty(), "{}: {:?}", wrong.len(), wrong.first());
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_no_name_of_a_map_put_in_and_out_under_a_read_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    restored_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_no_name_of_a_map_put_in_and_out_under_a_read_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    restored_scenario(&session, &peer).await
}

/// A map that arrives, and one that goes, makes a subscription whose
/// query leaves out the rule it describes evaluate afresh, and no other:
/// one that reaches no refused rule reads no map, so it holds no demand
/// on any.
async fn undisturbed_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let rule = placed("layer", "text")?;
    arrive(&branch, operator, facts_of(&unmapped(&rule)?)).await?;
    branch.refresh(operator).await?;
    let mut titles = branch.subscribe(query_of("doc/title")?);
    let mut bodies = branch.subscribe(query_of("mail/body")?);
    titles.poll(operator).await?;
    bodies.poll(operator).await?;
    assert_eq!((titles.recomputes(), bodies.recomputes()), (1, 1));

    let maps = [rule.source_map().expect("a map").encode()];
    let changes = [mapped(&rule.this(), &maps), unmapping(&rule.this(), &maps)];
    for (at, change) in changes.into_iter().enumerate() {
        arrive(&branch, operator, change).await?;
        branch.refresh(operator).await?;
        titles.poll(operator).await?;
        bodies.poll(operator).await?;
        assert_eq!(
            (titles.recomputes(), bodies.recomputes()),
            (1, at + 2),
            "a map changed"
        );
        assert!(titles.report().is_empty());
    }
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_a_subscription_reaching_no_refused_rule_alone_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    undisturbed_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_a_subscription_reaching_no_refused_rule_alone_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    undisturbed_scenario(&session, &peer).await
}

/// Maps a peer wrote that say nothing of the variable a refusal names do
/// not hide the one that does, though each comes before it in the order
/// maps are read in: one naming nothing, which is reported as one that
/// does not decode, and one naming another variable of the body, which
/// reads and is not.
async fn unhelpful_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = placed("layer", "text")?;
    let entity = rule.this();
    // A map naming nothing, as no release writes one: `{ "names": [] }`.
    let empty = Value::Bytes(b"\xa1\x65names\x80".to_vec());
    let elsewhere = map_of(&[("1", "title")])?;
    // Two names, as one of fewer is read first.
    let good = map_of(&[("0", "layer"), ("2", "title")])?;
    let held = [empty, elsewhere, good];
    assert!(held.is_sorted_by(|a, b| order(a, b).is_lt()), "{held:?}");

    let branch = seeded(operator, peer).await?;
    arrive(&branch, operator, facts_of(&rule)).await?;
    arrive(&branch, operator, mapped(&entity, &held)).await?;
    branch.refresh(operator).await?;
    for the in ["dialog.rule/error", "dialog.rule/invalid"] {
        let rows = reported(&branch, operator, the).await?;
        assert!(
            matches!(rows.as_slice(), [(of, why)] if *of == entity && why.contains("?layer")),
            "{the}: {rows:?}"
        );
    }
    assert_eq!(
        read_leaving_out(branch.query(), operator).await?,
        vec!["?layer"]
    );
    let invalid = reported(&branch, operator, "dialog.source/invalid").await?;
    assert!(
        invalid.is_empty(),
        "one that says nothing is as good a map: {invalid:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_passes_over_a_map_naming_another_variable_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    unhelpful_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_passes_over_a_map_naming_another_variable_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    unhelpful_scenario(&session, &peer).await
}

/// A map written into a channel by hand, as a `RuleFact` and as a batch
/// recording one, well formed or not, lands: it is the channel's data for
/// a tick. No report reads it, the rule it is on answers as before, and a
/// later commit and read through the stack are as they were.
async fn channel_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let rule = tag("heading")?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    // A peer's placed rule with no map, which a map read from the
    // channel would name.
    let placed = placed("layer", "text")?;
    arrive(&branch, operator, facts_of(&unmapped(&placed)?)).await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let tags = answers(&branch, operator, "doc/tag").await?;
    let mut before = Vec::new();
    for the in REPORTS {
        before.push(reported_by(stack.query(), operator, the).await?);
    }
    let mail: Entity = "channel:mail".parse()?;
    let good = placed.source_map().expect("a map").encode();
    for (at, is) in [good, Value::String("junk".into())].into_iter().enumerate() {
        let mut recorded = Changes::new();
        recorded.record_in(
            mail.clone(),
            names_attr(),
            maps_at(&placed.this()),
            is.clone(),
            dialog_corpus::Cardinality::Many,
        );
        let by_hand = RuleFact {
            the: names_attr(),
            of: maps_at(&placed.this()),
            is,
        };
        stack
            .transaction()
            .assert(by_hand.at(mail.clone()))
            .commit()
            .publish()
            .perform(operator)
            .await?;
        stack
            .transaction()
            .assert(recorded)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        stack
            .assert(
                dialog_query::the!("doc/note")
                    .of("doc:1".parse::<Entity>()?)
                    .is(format!("note {at}")),
            )
            .perform(operator)
            .await?;
        for (the, before) in REPORTS.into_iter().zip(&before) {
            assert_eq!(
                &reported_by(stack.query(), operator, the).await?,
                before,
                "{the}: a channel's map is read by no report"
            );
        }
        branch.refresh(operator).await?;
        assert_eq!(answers(&branch, operator, "doc/tag").await?, tags);
        assert!(
            stored(&branch, operator, "dialog.source/names")
                .await?
                .is_empty(),
            "nothing of it is stored"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_lands_a_hand_made_map_in_a_channel_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    channel_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lands_a_hand_made_map_in_a_channel_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    channel_scenario(&session, &peer).await
}
