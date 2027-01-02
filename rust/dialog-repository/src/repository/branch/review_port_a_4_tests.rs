//! Review probes for port A, fix round 5 (`wip/m1-port-a-cloud`,
//! 4981dbaf6..85a95c0b7): no stored data, a rule or a fact, local or a
//! peer's, changes what a read answers through a relation only the
//! notation lays (`dialog_query::notation::is_laid_only`).
//!
//! - Writes: a fact under a laid-only relation, asserted or retracted,
//!   into the primary, `memory:`, a durable layer, `session:`, a named
//!   session layer and a channel, through a branch and a stack, is
//!   refused, `ReservedRelation`, and nothing is written; so is an
//!   inductive head writing one into a durable layer, a channel or the
//!   primary.
//! - Reads of a peer's fact under the report: a constrained read, a laid
//!   rule chaining through the report, `unless` over the report, a
//!   stored rule's body reading the report, and a subscription with the
//!   fact arriving while it is live each answer no stored fact; nor does
//!   an entity-wildcard read, which fails (see `wildcard_scenario`).
//! - The upgrade meeting a reserved, a placed and a channel-concluding
//!   rule beside a valid one, each under an earlier entity: every valid
//!   rule answers, the three are set aside, reported and retractable.
//!
//! Each runs on the volatile and the filesystem providers.

use std::fmt::Debug;

use anyhow::Result;
use dialog_corpus::{
    Cardinality, Changes, DialogCorpusError, Entity, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{
    AttributeQuery, DeductiveRule, DeductiveRuleDescriptor, InductiveRule, Parameters, Premise,
    Proposition, Term,
};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError, LayerDeclaration, LayerType, Stack};

use super::rule_layer_tests::rule_facts;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A select's report relation, as the notation names one.
const REPORT: &str = "dialog.n.report.qabc123/c0";

/// A second report relation, which a laid rule derives from `REPORT`.
const CHAINED: &str = "dialog.n.report.qdef456/c0";

/// A concept's derived field, which a stored rule may conclude.
const DERIVED: &str = "dialog.n.c.aaaaaaaaaaaaaaaaaaaaaaaaaa/title";

fn var(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

/// A premise reading `attribute` of `?this` into `?text`.
fn reading(attribute: &str) -> serde_json::Value {
    serde_json::json!({
        "assert": { "with": { "title": { "the": attribute, "as": "text:" } } },
        "where": { "this": var("this"), "title": var("text") }
    })
}

/// A deduction concluding `attribute`'s text from `from`.
fn deducing(attribute: &str, from: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": attribute, "as": "text:" } } },
        "when": [reading(from)]
    }))?)
}

/// A deduction concluding `attribute`'s text from `doc/title`, its head
/// in `layer`, a constant or a variable.
fn placed(layer: serde_json::Value, attribute: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": attribute, "as": "text:", "in": layer } } },
        "when": [reading("doc/title")]
    }))?)
}

fn doc(n: u32) -> Entity {
    format!("doc:{n}").parse().expect("an entity")
}

fn notes() -> Entity {
    "memory:notes".parse().expect("a layer")
}

/// What reading `rule`'s conclusion answers on `branch`, `laid` over the
/// query, `of` the subject when one is given: each subject and its text,
/// sorted.
async fn answered<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &DeductiveRule,
    laid: &[&DeductiveRule],
    of: Option<&Entity>,
) -> Result<Vec<(Entity, Value)>> {
    let mut terms = Parameters::new();
    terms.insert(
        "this".into(),
        match of {
            Some(of) => Term::Constant(Value::Entity(of.clone())),
            None => Term::var("this"),
        },
    );
    terms.insert("text".into(), Term::var("text"));
    let mut query = branch.query();
    for rule in laid {
        query = query.with(*rule);
    }
    let rows = query
        .select(ConceptQuery {
            predicate: rule.conclusion().clone(),
            terms,
        })
        .perform(operator)
        .try_vec()
        .await?;
    let mut answered: Vec<(Entity, Value)> = rows
        .iter()
        .filter_map(|row| Some((row.entity().clone(), row.source().value_of("text")?.clone())))
        .collect();
    answered.sort_by_key(|(entity, value)| format!("{entity} {value:?}"));
    Ok(answered)
}

/// Every fact of `of` a read through `stack` finds in any layer, its
/// relation unbound: `relation value` pairs, sorted.
async fn wildcard<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    of: &Entity,
) -> Result<Vec<String>> {
    let query = AttributeQuery::new(
        Term::<QueryRelation>::var("a"),
        Term::from(of.clone()),
        Term::var("v"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    let rows: Vec<PremiseRow> = stack
        .query()
        .select(PremiseQuery::new(
            vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
            ["a", "v"],
        )?)
        .perform(operator)
        .try_vec()
        .await?;
    let mut found: Vec<String> = rows
        .iter()
        .map(|row| format!("{:?} {:?}", row.get("a"), row.get("v")))
        .collect();
    found.sort();
    Ok(found)
}

/// What `branch` reports under `attribute`, a rule diagnostic, by rule.
async fn diagnosed<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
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
        .perform(operator)
        .try_vec()
        .await?;
    let mut found: Vec<(Entity, String)> = rows
        .iter()
        .filter_map(|row| match row.source().value_of("text")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect();
    found.sort();
    found.dedup();
    Ok(found)
}

fn reserved<T: Debug>(result: &Result<T, CommitError>) -> bool {
    matches!(
        result,
        Err(CommitError::Fact(DialogCorpusError::ReservedRelation(said))) if said.contains("dialog.n.")
    )
}

/// A branch holding `doc:1 doc/title "hello"` and declaring
/// `memory:notes`, and a stack over it.
async fn fixture<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(
    crate::Repository<dialog_credentials::Credential>,
    Branch,
    Stack,
)> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes(), LayerType::Branch))
        .assert(
            dialog_query::the!("doc/title")
                .of(doc(1))
                .is("hello".to_owned()),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    Ok((repo, branch, stack))
}

/// `REPORT` of `doc:9` `"Z"`, asserted or retracted, into `layer` (the
/// primary for `None`).
fn forged(layer: Option<&Entity>, attribute: &str, retract: bool) -> Result<Changes> {
    let the: dialog_corpus::Relation = attribute.parse()?;
    let is = Value::String("Z".into());
    let mut changes = Changes::new();
    match (layer, retract) {
        (Some(at), false) => changes.associate_in(at.clone(), the, doc(9), is, Cardinality::Many),
        (None, false) => changes.associate(the, doc(9), is, Cardinality::Many),
        (Some(at), true) => changes.dissociate_in(at.clone(), the, doc(9), is),
        (None, true) => changes.dissociate(the, doc(9), is),
    }
    Ok(changes)
}

/// Every local write of a fact under a laid-only relation, into every
/// kind of layer, asserted or retracted, through a stack and a branch,
/// is refused with `ReservedRelation` and writes nothing: the branch's
/// revision stands, and no layer holds a fact of `doc:9`.
async fn writes_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (_, branch, stack) = fixture(operator, peer).await?;
    let layers: Vec<Option<Entity>> = vec![
        None,
        Some(dialog_corpus::memory_layer()),
        Some(notes()),
        Some(crate::session_layer()),
        Some("session:a".parse()?),
        Some(crate::channel_layer()),
        Some("channel:outbox".parse()?),
    ];
    let relations = [
        REPORT,
        "dialog.n.view.layer/row",
        "dialog.n.query.row/c0",
        "dialog.n.once.write/x",
        "dialog.n.live/holder",
    ];
    let mut failures = Vec::new();
    for layer in &layers {
        for attribute in relations {
            for retract in [false, true] {
                let said = format!("{layer:?} {attribute} retract={retract}");
                let before = branch.revision();
                let through_stack = stack
                    .transaction()
                    .assert(forged(layer.as_ref(), attribute, retract)?)
                    .commit()
                    .publish()
                    .perform(operator)
                    .await;
                if !reserved(&through_stack) {
                    failures.push(format!("stack {said}: {through_stack:?}"));
                }
                let through_branch = branch
                    .transaction()
                    .assert(forged(layer.as_ref(), attribute, retract)?)
                    .commit()
                    .publish()
                    .perform(operator)
                    .await;
                if !reserved(&through_branch) {
                    failures.push(format!("branch {said}: {through_branch:?}"));
                }
                if branch.revision() != before {
                    failures.push(format!("{said}: the branch moved"));
                }
                let held = wildcard(&stack, operator, &doc(9)).await?;
                if !held.is_empty() {
                    failures.push(format!("{said}: written {held:?}"));
                }
            }
        }
    }
    // An inductive rule writing one: into a durable layer, a channel,
    // the primary.
    for layer in [Some("memory:notes"), Some("channel:outbox"), None] {
        let mut text = serde_json::json!({ "the": REPORT, "as": "text:" });
        if let Some(layer) = layer {
            text["in"] = serde_json::json!(layer);
        }
        let rule: InductiveRule = serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "text": text } },
            "when": [reading("doc/title")]
        }))?;
        let before = branch.revision();
        let committed = stack
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(operator)
            .await;
        if !reserved(&committed) {
            failures.push(format!("inductive into {layer:?}: {committed:?}"));
        }
        if branch.revision() != before {
            failures.push(format!("inductive into {layer:?}: the branch moved"));
        }
        if !rule_facts(&branch, operator, &rule.this())
            .await?
            .is_empty()
        {
            failures.push(format!("inductive into {layer:?}: the rule is written"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_every_local_write_under_a_laid_relation_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    writes_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_every_local_write_under_a_laid_relation_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    writes_scenario(&session, &peer).await
}

/// A peer's facts under `REPORT`, of `doc:1` and of `doc:9`: no read
/// through a laid-only relation answers them. A constrained read, a
/// laid rule chaining from the report, `unless` over the report, a
/// stored rule reading the report, and a subscription that is live as
/// they arrive each answer what the rules derive from `doc/title` alone.
async fn peer_reads_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (repo, branch, _) = fixture(operator, peer).await?;
    let report = deducing(REPORT, "doc/title")?;
    let chained = deducing(CHAINED, REPORT)?;
    // `mail/unreported` of what has a title and no report.
    let unreported: DeductiveRule = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": "mail/unreported", "as": "text:" } } },
        "when": [reading("doc/title")],
        "unless": [reading(REPORT)]
    }))?;
    // A stored rule concluding a concept's derived field from the report.
    let derived = deducing(DERIVED, REPORT)?;
    branch
        .transaction()
        .assert(&derived)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let branch = repo.branch("main").open().perform(operator).await?;
    let hello = vec![(doc(1), Value::String("hello".into()))];

    let mut subscription = branch
        .subscribe(ConceptQuery {
            predicate: report.conclusion().clone(),
            terms: {
                let mut terms = Parameters::new();
                terms.insert("this".into(), Term::var("this"));
                terms.insert("text".into(), Term::var("text"));
                terms
            },
        })
        .with(&report);
    let first = subscription
        .poll(operator)
        .await?
        .expect("the first poll evaluates");
    assert_eq!(first.asserted.len(), 1, "the subscription's first rows");

    let mut changes = Changes::new();
    for of in [doc(1), doc(9)] {
        dialog_query::AttributeStatement {
            the: REPORT.parse()?,
            of,
            is: Value::String("Z".into()),
            cardinality: Some(dialog_query::Cardinality::Many),
        }
        .assert(&mut changes);
    }
    arrive(&branch, operator, changes).await?;
    branch.refresh(operator).await?;

    let delta = subscription.poll(operator).await?;
    assert!(
        delta
            .as_ref()
            .is_none_or(|delta| delta.asserted.is_empty() && delta.retracted.is_empty()),
        "the live subscription moves on no stored fact: {delta:?}"
    );
    assert_eq!(
        answered(&branch, operator, &report, &[&report], None).await?,
        hello,
        "a read of the report"
    );
    assert_eq!(
        answered(&branch, operator, &report, &[&report], Some(&doc(9))).await?,
        Vec::new(),
        "a read of the report constrained to the forged subject"
    );
    assert_eq!(
        answered(&branch, operator, &report, &[&report], Some(&doc(1))).await?,
        hello,
        "a read of the report constrained to the real subject"
    );
    assert_eq!(
        answered(&branch, operator, &chained, &[&report, &chained], None).await?,
        hello,
        "a laid rule chaining from the report"
    );
    assert_eq!(
        answered(&branch, operator, &chained, &[&chained], None).await?,
        Vec::new(),
        "a laid rule chaining from the report, the report's rule not laid"
    );
    assert_eq!(
        answered(&branch, operator, &unreported, &[&unreported], None).await?,
        hello,
        "unless over the report, no rule laid for it"
    );
    assert_eq!(
        answered(&branch, operator, &derived, &[], None).await?,
        Vec::new(),
        "a stored rule reading the report"
    );
    assert_eq!(
        answered(&branch, operator, &derived, &[&report], None).await?,
        hello,
        "a stored rule reading the report, laid over the read"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_answers_no_peers_fact_under_a_report_on_any_read_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    peer_reads_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_no_peers_fact_under_a_report_on_any_read_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    peer_reads_scenario(&session, &peer).await
}

/// A peer's fact under `REPORT`, of `doc:9`, arrived: a read of every
/// fact of `doc:9`, its relation unbound, answers no fact under a
/// relation only the notation lays, as every read naming the relation
/// does. Fails at 85a95c0b7: the read answers
/// `dialog.n.report.qabc123/c0 "Z"`. `select_ordered` leaves out a
/// laid-only relation only where the selector names it
/// (`input.attribute()`); a selector with no attribute, or one with an
/// attribute prefix, reads the stored fact. Not introduced by this range:
/// such a read answered it before as well.
async fn wildcard_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (_, branch, _) = fixture(operator, peer).await?;
    let mut changes = Changes::new();
    dialog_query::AttributeStatement {
        the: REPORT.parse()?,
        of: doc(9),
        is: Value::String("Z".into()),
        cardinality: Some(dialog_query::Cardinality::Many),
    }
    .assert(&mut changes);
    dialog_query::AttributeStatement {
        the: "doc/title".parse()?,
        of: doc(9),
        is: Value::String("nine".into()),
        cardinality: Some(dialog_query::Cardinality::Many),
    }
    .assert(&mut changes);
    arrive(&branch, operator, changes).await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let found = wildcard(&stack, operator, &doc(9)).await?;
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("doc/title"), "{found:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_answers_no_peers_laid_fact_through_an_entity_wildcard_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    wildcard_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_no_peers_laid_fact_through_an_entity_wildcard_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    wildcard_scenario(&session, &peer).await
}

/// A peer's rule concluding the report alone, arrived: a read of the
/// report, the notation's own rule laid over it, answers what the laid
/// rule derives, and its report says it left the peer's rule out, as a
/// read says it of any rule concluding what it asks for. Fails at
/// 85a95c0b7: the read reports nothing left out. `stored_body` leaves a
/// rule concluding nothing but laid-only relations (`Laid::Only`) out of
/// every read with no entry, the read of that very relation included.
/// Introduced by this range (the S1 split); at 4981dbaf6 every such
/// rule was dropped from every read's report.
async fn left_out_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (repo, branch, _) = fixture(operator, peer).await?;
    let report = deducing(REPORT, "doc/title")?;
    let forged = deducing(REPORT, "doc/forged")?;
    let mut changes = Changes::new();
    (&forged).assert(&mut changes);
    arrive(&branch, operator, changes).await?;
    let branch = repo.branch("main").open().perform(operator).await?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let (rows, said) = branch
        .query()
        .with(&report)
        .select(ConceptQuery {
            predicate: report.conclusion().clone(),
            terms,
        })
        .perform(operator)
        .try_report()
        .await?;
    assert_eq!(rows.len(), 1, "the laid rule answers");
    let entries = said.entries();
    assert!(
        entries.iter().any(|entry| matches!(
            entry,
            crate::Entry::RuleSkipped { rule, reason: crate::RuleError::Reserved { .. }, .. }
                if *rule == forged.this()
        )),
        "the read says it left the peer's rule out: {entries:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reports_a_peers_rule_left_out_of_a_read_of_the_report_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    left_out_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reports_a_peers_rule_left_out_of_a_read_of_the_report_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    left_out_scenario(&session, &peer).await
}

/// `rule`'s body facts, moved to a fresh entity as an earlier release
/// stored them, arrived on `branch`.
async fn stored_earlier<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    rule: &DeductiveRule,
    body: Vec<u8>,
) -> Result<Entity> {
    let scratch = test_repo(operator, peer).await;
    let scratch = scratch.branch("main").open().perform(operator).await?;
    let mut written = Changes::new();
    rule.assert(&mut written);
    arrive(&scratch, operator, written).await?;
    let before = Entity::new()?;
    let mut changes = Changes::new();
    for fact in rule_facts(&scratch, operator, &rule.this()).await? {
        let is = match fact.the.to_string().as_str() {
            "dialog.rule/source" => Value::Bytes(body.clone()),
            _ => fact.is,
        };
        dialog_query::AttributeStatement {
            the: dialog_query::Relation::from(fact.the),
            of: before.clone(),
            is,
            cardinality: Some(dialog_query::Cardinality::Many),
        }
        .assert(&mut changes);
    }
    arrive(branch, operator, changes).await?;
    Ok(before)
}

/// A reserved, a placed and a channel-concluding rule, beside two valid
/// ones, each stored by an earlier release under an entity other than
/// its identity: the upgrade completes, both valid rules answer, and the
/// three are listed in `set_aside`, reported under `dialog.rule/error`
/// with their reasons, answer nothing, and are retracted by their
/// authors, after which none is reported. The channel-concluding one has no
/// definition, so it is left as it is, in `undecodable`, and reported as a
/// rule that cannot be stored.
async fn upgrade_mix_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (repo, branch, _) = fixture(operator, peer).await?;
    let subject = deducing("mail/subject", "doc/title")?;
    let body = deducing("mail/body", "doc/title")?;
    let report = deducing(REPORT, "doc/title")?;
    let into_text = placed(serde_json::json!({ "?": { "name": "text" } }), "mail/note")?;
    for rule in [&subject, &body, &report, &into_text] {
        stored_earlier(&branch, operator, peer, rule, rule.encode()).await?;
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": "mail/sent", "as": "text:", "in": "channel:" } } },
        "when": [reading("doc/title")]
    }))?;
    let into_channel = descriptor.compile_unstored()?.encode();
    let into_channel = stored_earlier(&branch, operator, peer, &into_text, into_channel).await?;
    branch.refresh(operator).await?;

    let upgraded = branch.migrate().perform(operator).await?.rules;
    let mut set_aside = upgraded.set_aside.clone();
    set_aside.sort();
    let mut expected = vec![report.this(), into_text.this()];
    expected.sort();
    assert_eq!(set_aside, expected, "set aside: {upgraded:?}");
    assert_eq!(
        upgraded.undecodable,
        vec![into_channel.clone()],
        "{upgraded:?}"
    );

    let branch = repo.branch("main").load().perform(operator).await?;
    let hello = vec![(doc(1), Value::String("hello".into()))];
    for rule in [&subject, &body] {
        assert_eq!(answered(&branch, operator, rule, &[], None).await?, hello);
    }
    for rule in [&report, &into_text] {
        assert_eq!(
            answered(&branch, operator, rule, &[], None).await?,
            Vec::new()
        );
    }
    let errors = diagnosed(&branch, operator, "dialog.rule/error").await?;
    let reasons: Vec<(Entity, &str)> = errors
        .iter()
        .map(|(entity, reason)| (entity.clone(), reason.split(':').next().unwrap_or_default()))
        .collect();
    let mut wanted = vec![
        (report.this(), "reserved"),
        (into_text.this(), "placed"),
        (into_channel.clone(), "ill-typed"),
    ];
    wanted.sort();
    assert_eq!(reasons, wanted, "{errors:?}");

    for rule in [&report, &into_text] {
        branch
            .transaction()
            .retract(rule)
            .commit()
            .publish()
            .perform(operator)
            .await?;
    }
    let branch = repo.branch("main").load().perform(operator).await?;
    assert_eq!(
        diagnosed(&branch, operator, "dialog.rule/error").await?,
        errors
            .into_iter()
            .filter(|(entity, _)| *entity == into_channel)
            .collect::<Vec<_>>(),
        "retracted, neither is reported"
    );
    for rule in [&subject, &body] {
        assert_eq!(answered(&branch, operator, rule, &[], None).await?, hello);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_upgrades_past_a_reserved_a_placed_and_a_channel_rule_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    upgrade_mix_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_past_a_reserved_a_placed_and_a_channel_rule_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgrade_mix_scenario(&session, &peer).await
}
