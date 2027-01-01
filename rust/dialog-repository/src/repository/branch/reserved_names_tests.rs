//! R39: nothing an application or a rule writes names a `dialog.`
//! relation, but the three declarations an application still writes
//! until each moves to a command (`dialog.layer/type`,
//! `dialog.command/status`, `dialog.site.param/*`). For a name under
//! each prefix the engine keeps (a rule's storage and its reports, a
//! concept's marker, a layer's pointer, a command's and a provider's
//! row, a durable layer's pointer):
//!
//! - an application's write of it, into the primary or into `session:`,
//!   is refused, `ReservedRelation`, and writes nothing;
//! - a rule concluding it is refused where it is installed: a deduction
//!   with `RuleError::Reserved`, an induction writing it into the
//!   primary, `memory:` or `session:` with `ReservedRelation`; neither
//!   writes anything of the rule;
//! - the engine's own writes of these names keep working: a rule
//!   installed through the API is stored, and answers;
//! - a peer's rule concluding it arrives already written: it is held, set
//!   aside and reported (`dialog.rule/invalid`, `dialog.rule/error`),
//!   answers nothing, and every other rule answers as before;
//! - a peer's fact under it arrives already written: the branch still
//!   opens and answers what it answered before;
//! - a peer's rule retracting another rule's body arrives already
//!   written: its firing is set aside and reported, and the rule it names
//!   stays installed and answers.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::tree::is_engine_written;
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::{InduceDescriptor, InductiveRuleDescriptor};
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Parameters, Term,
};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};
use std::fmt::Debug;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

use super::rule_layer_tests::rule_facts;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A name under each prefix an application wrote before, each the
/// engine's alone now.
const KEPT: [&str; 9] = [
    "dialog.rule/conclusion",
    "dialog.rule/invalid",
    "dialog.concept/transient",
    "dialog.layer/revision",
    "dialog.layer/branch",
    "dialog.command/invoked",
    "dialog.provider/command",
    "dialog.branch/revision",
    "dialog.migration/written-again",
];

/// A deduction concluding `attribute`'s text from `doc/title`.
fn concluding(attribute: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": attribute, "as": "text:" } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "text" } }
            }
        }]
    }))?)
}

/// An induction writing `attribute`'s text into `layer` from `doc/title`.
fn inducing(attribute: &str, layer: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "text": { "the": attribute, "as": "text:", "in": layer } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "text" } }
            }
        }]
    }))?)
}

/// `attribute` of `doc:9`, `"Z"`, as an application writes it.
fn forged(attribute: &str) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: attribute.parse()?,
        of: "doc:9".parse()?,
        is: Value::String("Z".into()),
        cardinality: Some(Cardinality::Many),
    })
}

/// What a read of `rule`'s conclusion answers on `branch`: each subject
/// and its text.
async fn answered<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<(Entity, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: rule.conclusion().clone(),
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut answered: Vec<(Entity, Value)> = rows
        .iter()
        .filter_map(|row| Some((row.entity().clone(), row.source().value_of("text")?.clone())))
        .collect();
    answered.sort_by_key(|(entity, value)| format!("{entity} {value:?}"));
    Ok(answered)
}

/// What `branch` answers under the rule report `attribute`: each rule's
/// entity and its text.
async fn diagnosed<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    attribute: &str,
) -> Result<Vec<(Entity, String)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": {
                "text": { "the": attribute, "as": "text:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| match row.source().value_of("text")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect())
}

/// What `branch` holds of `doc:9`.
async fn held<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<dialog_corpus::Fact>> {
    Ok(branch
        .claims()
        .select(dialog_corpus::Selector::new().of("doc:9".parse::<Entity>()?))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?)
}

/// A branch holding `doc:1`'s title.
async fn seeded<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    name: &str,
) -> Result<(
    crate::Repository<dialog_credentials::Credential>,
    crate::Branch,
)> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch(name).open().perform(session).await?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of("doc:1".parse::<Entity>()?)
                .is("hello".to_owned()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    let branch = repo.branch(name).open().perform(session).await?;
    Ok((repo, branch))
}

/// A statement an embedder defines that writes `attribute` as the
/// engine's own (`Update::record`): only a name the engine writes through
/// a statement is taken so, and any other is the application's.
struct Recording(&'static str);

impl dialog_corpus::Statement for Recording {
    fn assert(self, update: &mut impl dialog_corpus::Update) {
        update.record(
            self.0.parse().expect("an attribute"),
            "doc:9".parse().expect("an entity"),
            Value::String("Z".into()),
            dialog_corpus::Cardinality::One,
        );
    }

    fn retract(self, update: &mut impl dialog_corpus::Update) {
        update.unrecord(
            self.0.parse().expect("an attribute"),
            "doc:9".parse().expect("an entity"),
            Value::String("Z".into()),
        );
    }
}

/// Whether `result` refused a write naming `attribute`.
fn reserved<T: Debug>(result: &Result<T, crate::CommitError>, attribute: &str) -> bool {
    matches!(
        result,
        Err(crate::CommitError::Fact(
            dialog_corpus::DialogCorpusError::ReservedRelation(said)
        )) if said.contains(attribute)
    )
}

/// An application's write and a rule's install, as this replica makes
/// them: each refused, and nothing written.
async fn local_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let hello = vec![("doc:1".parse::<Entity>()?, Value::String("hello".into()))];
    let unrelated = concluding("mail/subject")?;
    let (_repo, branch) = seeded(session, peer, "main").await?;
    for attribute in KEPT {
        for into in ["primary", "session:"] {
            let before = branch.revision();
            let statement = forged(attribute)?;
            let transaction = match into {
                "primary" => branch.transaction().assert(statement),
                _ => branch
                    .transaction()
                    .assert(statement.at(crate::session_layer())),
            };
            let committed = transaction.commit().publish().perform(session).await;
            assert!(
                reserved(&committed, attribute),
                "{attribute} into {into}: {committed:?}"
            );
            assert_eq!(
                branch.revision(),
                before,
                "{attribute} into {into}: nothing is written"
            );
        }
        assert!(
            held(&branch, session).await?.is_empty(),
            "{attribute}: nothing held"
        );

        // A statement recording it as the engine's carries it no further,
        // but where the engine writes it through a statement itself.
        if !is_engine_written(attribute) {
            let before = branch.revision();
            let committed = branch
                .transaction()
                .assert(Recording(attribute))
                .commit()
                .publish()
                .perform(session)
                .await;
            assert!(
                reserved(&committed, attribute),
                "{attribute} recorded: {committed:?}"
            );
            assert_eq!(
                branch.revision(),
                before,
                "{attribute} recorded: nothing is written"
            );
        }

        // A deduction concluding it is refused where it is installed.
        let rule = concluding(attribute)?;
        let before = branch.revision();
        let committed = branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(session)
            .await;
        assert!(
            matches!(
                &committed,
                Err(crate::CommitError::InvalidRule {
                    rule: refused,
                    reason: crate::RuleError::Reserved { attribute: said },
                }) if *refused == rule.this() && said == attribute
            ),
            "{attribute}: {committed:?}"
        );
        assert_eq!(branch.revision(), before, "{attribute}: nothing is written");
        assert!(
            rule_facts(&branch, session, &rule.this()).await?.is_empty(),
            "{attribute}: no fact of the rule is written"
        );

        // An induction writing it into any layer is refused alike.
        for layer in ["memory:", "session:"] {
            let rule = inducing(attribute, layer)?;
            let before = branch.revision();
            let committed = branch
                .transaction()
                .assert(&rule)
                .commit()
                .publish()
                .perform(session)
                .await;
            assert!(
                reserved(&committed, attribute),
                "{attribute} into {layer}: {committed:?}"
            );
            assert_eq!(
                branch.revision(),
                before,
                "{attribute} into {layer}: nothing written"
            );
            assert!(
                rule_facts(&branch, session, &rule.this()).await?.is_empty(),
                "{attribute} into {layer}: no fact of the rule is written"
            );
        }
    }

    // The engine's own writes keep working: a rule installed through the
    // API is stored and answers.
    branch
        .transaction()
        .assert(&unrelated)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(
        !rule_facts(&branch, session, &unrelated.this())
            .await?
            .is_empty()
    );
    let subject = concluding("mail/subject")?;
    assert_eq!(answered(&branch, session, &subject).await?, hello);
    Ok(())
}

/// What a peer wrote of these names, arriving already written and
/// pulled: the branch opens, the peer's rules concluding them are set
/// aside and reported, and everything else answers as before.
async fn peer_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let hello = vec![("doc:1".parse::<Entity>()?, Value::String("hello".into()))];
    let unrelated = concluding("mail/subject")?;
    let (repo, local) = seeded(session, peer, "peered").await?;
    local
        .transaction()
        .assert(&unrelated)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    let rules: Vec<DeductiveRule> = KEPT
        .iter()
        .map(|attribute| concluding(attribute))
        .collect::<Result<_>>()?;
    for rule in &rules {
        rule.assert(&mut changes);
    }
    for attribute in KEPT {
        forged(attribute)?.assert(&mut changes);
    }
    arrive(&remote, session, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let local = repo.branch("peered").open().perform(session).await?;
    assert_eq!(
        held(&local, session).await?.len(),
        KEPT.len(),
        "the peer's facts are held"
    );

    let invalid = diagnosed(&local, session, "dialog.rule/invalid").await?;
    let error = diagnosed(&local, session, "dialog.rule/error").await?;
    for (rule, attribute) in rules.iter().zip(KEPT) {
        assert!(
            !rule_facts(&local, session, &rule.this()).await?.is_empty(),
            "{attribute}: the peer's rule is held"
        );
        assert!(
            invalid
                .iter()
                .any(|(entity, reason)| *entity == rule.this() && reason.contains(attribute)),
            "{attribute}: reported invalid: {invalid:?}"
        );
        assert!(
            error
                .iter()
                .any(|(entity, reason)| *entity == rule.this() && reason.starts_with("reserved:")),
            "{attribute}: reported under error: {error:?}"
        );
        // The read holds the peer's own fact under the name, `doc:9`, as
        // data; the rule derives nothing beside it.
        let read = answered(&local, session, rule).await?;
        assert!(
            !read.iter().any(|(entity, _)| entity.to_string() == "doc:1"),
            "{attribute}: the peer's rule derives nothing: {read:?}"
        );
    }
    // The peer's `dialog.rule/invalid` fact is no report: the reports a
    // branch answers are of the rules it holds.
    assert!(
        !invalid
            .iter()
            .any(|(entity, _)| entity.to_string() == "doc:9"),
        "a peer's fact forges no report: {invalid:?}"
    );
    assert_eq!(
        answered(&local, session, &unrelated).await?,
        hello,
        "an unrelated rule answers as before"
    );

    // A peer's rule retracting another rule's body, arriving already
    // written: its firing is set aside and reported, and the rule it
    // names stays installed and answers.
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let retracting: InductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "retract!": { "with": { "body": {
            "the": "dialog.rule/source", "as": "bytes:", "cardinality": "many"
        } } },
        "when": [{
            "assert": { "with": {
                "target": { "the": "kill/target" },
                "bytes": { "the": "kill/bytes", "as": "bytes:" }
            } },
            "where": { "this": var("cmd"), "target": var("this"), "bytes": var("body") }
        }]
    }))?;
    let retracting = retracting.compile()?;
    let mut changes = Changes::new();
    (&retracting).assert(&mut changes);
    arrive(&local, session, changes).await?;
    local.refresh(session).await?;
    let command: Entity = "cmd:kill".parse()?;
    local
        .transaction()
        .assert(AttributeStatement {
            the: "kill/target".parse()?,
            of: command.clone(),
            is: Value::Entity(unrelated.this()),
            cardinality: Some(Cardinality::Many),
        })
        .assert(AttributeStatement {
            the: "kill/bytes".parse()?,
            of: command,
            is: Value::Bytes(unrelated.encode()),
            cardinality: Some(Cardinality::Many),
        })
        .commit()
        .publish()
        .perform(session)
        .await?;
    let reasons = local.overlay().scan(
        &dialog_corpus::Selector::new()
            .the("dialog.rule/set-aside".parse()?)
            .of(retracting.this()),
    );
    assert!(
        matches!(reasons.as_slice(), [reason]
            if matches!(&reason.is, Value::String(why) if why.contains("dialog.rule/source"))),
        "the firing is set aside and reported: {reasons:?}"
    );
    let local = repo.branch("peered").open().perform(session).await?;
    assert!(
        !rule_facts(&local, session, &unrelated.this())
            .await?
            .is_empty(),
        "the rule the peer's firing names stays installed"
    );
    assert_eq!(
        answered(&local, session, &unrelated).await?,
        hello,
        "and answers"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_name_the_engine_keeps_from_this_replica_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    local_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_name_the_engine_keeps_from_this_replica_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    local_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_sets_aside_what_a_peer_wrote_of_a_name_the_engine_keeps_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    peer_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_what_a_peer_wrote_of_a_name_the_engine_keeps_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    peer_scenario(&session, &peer).await
}

/// The effect that writes the text `?v` as the entry `key` of the collection
/// `domain`, into `layer` where one is named, of everything `doc/title` and
/// `doc/key` say `?v` and `?k` of.
fn entering(what: &str, domain: &str, key: &Json, layer: Option<&str>) -> Result<InductiveRule> {
    let mut attribute = json!({
        "the": { "domain": domain, "keyed": "dictionary" }, "as": "text:", "cardinality": "many"
    });
    if let Some(layer) = layer {
        attribute["in"] = json!(layer);
    }
    let var = |name: &str| json!({ "?": { "name": name } });
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "induce": { what: [
            { "attribute": attribute, "of": var("this"), "is": var("v"), "key": key }
        ] },
        "when": [{
            "assert": { "with": {
                "v": { "the": "doc/title", "as": "text:" },
                "k": { "the": "doc/key", "as": "text:" }
            } },
            "where": { "this": var("this"), "v": var("v"), "k": var("k") }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// A rule writing an entry of a collection under `dialog.` is refused at the
/// commit as one writing a relation there is, whether the entry is named or
/// bound by the body, asserted or retracted, and nothing lands. What a rule
/// may write is taken: the entry that is a declaration, a page's parameter,
/// a channel's dispatch, and a collection of the application's own.
async fn entry_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let (bound, named) = (json!({ "?": { "name": "k" } }), json!("y"));
    let commit = async |rule: InductiveRule| {
        let transaction = branch.transaction().assert(rule);
        transaction.commit().publish().perform(session).await
    };
    let start = branch.revision();
    for what in ["assert", "retract"] {
        for (key, said) in [(&bound, "dialog.db/_"), (&named, "dialog.db/y")] {
            for layer in [None, Some("memory:"), Some("session:"), Some("memory:b")] {
                let refused = commit(entering(what, "dialog.db", key, layer)?).await;
                assert!(
                    reserved(&refused, said),
                    "{what} {said} {layer:?}: {refused:?}"
                );
                assert_eq!(branch.revision(), start, "{what} {said} {layer:?}");
            }
        }
    }
    let kind = json!("type");
    for (domain, key, layer) in [
        ("dialog.layer", &kind, None),
        ("dialog.site.param", &bound, None),
        ("dialog.db", &bound, Some("channel:")),
        ("demo.db", &bound, None),
    ] {
        let taken = commit(entering("assert", domain, key, layer)?).await;
        assert!(taken.is_ok(), "{domain} {key} {layer:?}: {taken:?}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_an_effect_that_writes_an_entry_the_engine_keeps_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    entry_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_refuses_an_effect_that_writes_an_entry_the_engine_keeps_on_a_volatile_branch`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_an_effect_that_writes_an_entry_the_engine_keeps_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    entry_scenario(&session, &peer).await
}
