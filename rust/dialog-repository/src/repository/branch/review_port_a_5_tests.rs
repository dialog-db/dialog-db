//! Review probes for port A, fix round 6 (`wip/m1-port-a-cloud`,
//! 402c5cadf..af484046f): a peer's rule concluding a relation only the
//! notation lays is reported left out of every read that reaches it, and
//! no read naming no relation answers a peer's stored fact under one.
//!
//! - Every laid family (`dialog_query::notation::LAID`, the bare
//!   namespace and a family listed nowhere): a read of the relation,
//!   with the notation's rule laid over it or not, reports the peer's
//!   rule `RuleSkipped` with `RuleError::Reserved`, and answers nothing
//!   of it.
//! - A peer's rule concluding a laid relation beside an ordinary one: a
//!   read of either, through a concept and through a select, reports it
//!   left out, and a live subscription answers nothing of it, while a
//!   valid rule concluding the ordinary relation answers.
//! - Every selector shape naming no relation (an entity, a value, an
//!   attribute prefix reaching `dialog.n`, a name, a name shape, a
//!   range), through a branch's claims and through a stack reading a
//!   durable layer, answers no peer's fact under a laid relation, and
//!   still answers the facts under a stored family (`dialog.n.c`) and
//!   under a namespace that only shares the first bytes (`dialog.notes`).
//!
//! Each runs on the volatile and the filesystem providers, and each
//! passes at af484046f. With `stored_body`'s `Laid::Only` arm put back to
//! `None`, the family probes fail for every family but the bare
//! namespace (which `reserved_conclusion` refuses on its own); with the
//! wildcard filter in `select_ordered` disabled, every shape and the
//! stack read answer the peer's laid facts. The shapes read through a
//! query's environment (`QueryEnv`), as every select, premise and rule
//! body does: `Branch::claims` is the raw index and answers them, named
//! or not, as it did before this range.

use anyhow::Result;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, NameShape, Selector, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::notation::is_own;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeQuery, DeductiveRule, Parameters, Premise, Proposition, Term};
use futures_util::{StreamExt as _, TryStreamExt as _};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::repository::branch::session::{QueryEnv, QueryLayer};
use crate::repository::source::Source;
use crate::{Branch, Entry, LayerDeclaration, LayerType, RuleError};
use dialog_capability::Provider;
use dialog_effects::authority::Identify;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A relation of each laid family, the bare namespace, and a family no
/// constant names.
const LAID: &[&str] = &[
    "dialog.n.report.qabc123/c0",
    "dialog.n.query.row/c0",
    "dialog.n.once.write/c0",
    "dialog.n.view.layer/row",
    "dialog.n.live/holder",
    "dialog.n.unrule/x",
    "dialog.n.several/x",
    "dialog.n.all/x",
    "dialog.n/x",
    "dialog.n.zzz/x",
];

/// A concept's derived field: a family of stored rules. No fact is stored
/// under one on purpose, and a peer's would pass for what the rule derives
/// (#1055), so a read answers it no more than one under a laid relation.
const DERIVED: &str = "dialog.n.c.aaaaaaaaaaaaaaaaaaaaaaaaaa/title";

/// A relation that shares `dialog.n`'s first bytes and is no notation's.
const NOTES: &str = "dialog.notes/x";

fn var(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

/// A deduction concluding each of `attributes` from `from`: the first
/// as `?text`, each after it as `?text<n>`, each read from `from`.
fn deducing(attributes: &[&str], from: &str) -> Result<DeductiveRule> {
    let mut with = serde_json::Map::new();
    let mut when = Vec::new();
    for (at, attribute) in attributes.iter().enumerate() {
        let name = match at {
            0 => "text".to_string(),
            _ => format!("text{at}"),
        };
        with.insert(
            name.clone(),
            serde_json::json!({ "the": attribute, "as": "text:" }),
        );
        when.push(serde_json::json!({
            "assert": { "with": { "title": { "the": from, "as": "text:" } } },
            "where": { "this": var("this"), "title": var(&name) }
        }));
    }
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": with },
        "when": when
    }))?)
}

fn doc(n: u32) -> Entity {
    format!("doc:{n}").parse().expect("an entity")
}

fn notes() -> Entity {
    "memory:notes".parse().expect("a layer")
}

fn hello() -> Vec<(Entity, Value)> {
    vec![(doc(1), Value::String("hello".into()))]
}

/// A branch holding `doc:1 doc/title "hello"` and `doc:9 doc/forged
/// "Z"`, and declaring `memory:notes`.
async fn fixture<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(crate::Repository<dialog_credentials::Credential>, Branch)> {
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
        .assert(
            dialog_query::the!("doc/forged")
                .of(doc(9))
                .is("Z".to_owned()),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok((repo, branch))
}

/// A read of `attribute` as `?text` of `?this` on `branch`, `laid` over
/// it: its rows, sorted, and its report's entries.
async fn read<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    attribute: &str,
    laid: &[&DeductiveRule],
) -> Result<(Vec<(Entity, Value)>, Vec<Entry>)> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let mut query = branch.query();
    for rule in laid {
        query = query.with(*rule);
    }
    let (rows, report) = query
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": {
                "text": { "the": attribute, "as": "text:" }
            }}))?,
            terms,
        })
        .perform(operator)
        .try_report()
        .await?;
    let mut answered: Vec<(Entity, Value)> = rows
        .iter()
        .filter_map(|row| Some((row.entity().clone(), row.source().value_of("text")?.clone())))
        .collect();
    answered.sort_by_key(|(entity, value)| format!("{entity} {value:?}"));
    Ok((answered, report.entries()))
}

/// Whether `entries` say `rule` was left out as reserved.
fn left_out(entries: &[Entry], rule: &DeductiveRule) -> bool {
    entries.iter().any(|entry| {
        matches!(
            entry,
            Entry::RuleSkipped { rule: skipped, reason: RuleError::Reserved { .. }, .. }
                if *skipped == rule.this()
        )
    })
}

/// A peer's rule concluding a relation of each laid family, arrived: a
/// read of that relation, the notation's rule laid over it or not,
/// answers nothing of the peer's rule and says it left it out.
async fn every_family_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (repo, branch) = fixture(operator, peer).await?;
    let mut forged = Vec::new();
    let mut changes = Changes::new();
    for relation in LAID {
        let rule = deducing(&[relation], "doc/forged")?;
        (&rule).assert(&mut changes);
        forged.push(rule);
    }
    arrive(&branch, operator, changes).await?;
    let branch = repo.branch("main").open().perform(operator).await?;
    let mut failures = Vec::new();
    for (relation, rule) in LAID.iter().zip(&forged) {
        // The bare namespace is reserved outright: a rule laid over a
        // query concluding it is refused, as before this range.
        if *relation != "dialog.n/x" {
            let laid = deducing(&[relation], "doc/title")?;
            let (rows, entries) = read(&branch, operator, relation, &[&laid]).await?;
            if rows != hello() || !left_out(&entries, rule) {
                failures.push(format!("{relation}, laid: {rows:?} {entries:?}"));
            }
        }
        let (rows, entries) = read(&branch, operator, relation, &[]).await?;
        if !rows.is_empty() || !left_out(&entries, rule) {
            failures.push(format!("{relation}, none laid: {rows:?} {entries:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_reports_a_peers_rule_left_out_for_every_laid_family_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    every_family_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reports_a_peers_rule_left_out_for_every_laid_family_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    every_family_scenario(&session, &peer).await
}

/// A read of `attribute` of `?this` through a select of one premise:
/// each subject and value, and the report's entries.
async fn selected<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    attribute: &str,
) -> Result<(Vec<String>, Vec<Entry>)> {
    let query = AttributeQuery::new(
        Term::from(attribute.parse::<QueryRelation>()?),
        Term::var("this"),
        Term::var("v"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    let (rows, report): (Vec<PremiseRow>, _) = branch
        .query()
        .select(PremiseQuery::new(
            vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
            ["this", "v"],
        )?)
        .perform(operator)
        .try_report()
        .await?;
    let mut found: Vec<String> = rows
        .iter()
        .map(|row| format!("{:?} {:?}", row.get("this"), row.get("v")))
        .collect();
    found.sort();
    Ok((found, report.entries()))
}

/// A peer's rule concluding a select's report beside `mail/subject`,
/// arrived beside a valid rule concluding `mail/subject`: a read of
/// `mail/subject` through a concept and through a select, and a read of
/// the report with its rule laid, each answer the valid rule's rows and
/// say the peer's rule was left out; a live subscription to
/// `mail/subject` answers the valid rule's rows alone.
async fn beside_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (repo, branch) = fixture(operator, peer).await?;
    let report = LAID[0];
    let valid = deducing(&["mail/subject"], "doc/title")?;
    branch
        .transaction()
        .assert(&valid)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let beside = deducing(&["mail/subject", report], "doc/forged")?;
    let mut changes = Changes::new();
    (&beside).assert(&mut changes);
    arrive(&branch, operator, changes).await?;
    let branch = repo.branch("main").open().perform(operator).await?;

    let (rows, entries) = read(&branch, operator, "mail/subject", &[]).await?;
    assert_eq!(rows, hello(), "through a concept");
    assert!(
        left_out(&entries, &beside),
        "through a concept: {entries:?}"
    );

    let (rows, entries) = selected(&branch, operator, "mail/subject").await?;
    assert_eq!(rows.len(), 1, "through a select: {rows:?}");
    assert!(left_out(&entries, &beside), "through a select: {entries:?}");

    let laid = deducing(&[report], "doc/title")?;
    let (rows, entries) = read(&branch, operator, report, &[&laid]).await?;
    assert_eq!(rows, hello(), "the report");
    assert!(left_out(&entries, &beside), "the report: {entries:?}");

    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let mut subscription = branch.subscribe(ConceptQuery {
        predicate: valid.conclusion().clone(),
        terms,
    });
    let first = subscription
        .poll(operator)
        .await?
        .expect("the first poll evaluates");
    assert_eq!(first.asserted.len(), 1, "a live subscription: {first:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_reports_a_peers_rule_concluding_a_laid_relation_beside_another_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    beside_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reports_a_peers_rule_concluding_a_laid_relation_beside_another_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    beside_scenario(&session, &peer).await
}

/// The relations of what `selector` finds through one query's
/// environment over `branch`, built as a query builds it: the read
/// every select, premise and rule body makes.
async fn claimed<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    selector: Selector<Constrained>,
) -> Result<Vec<String>> {
    let principal = Identify.perform(operator).await?;
    let overlay = QueryLayer::from(branch).overlay(&principal);
    let view = QueryEnv::new(vec![Source::from(branch.clone())], overlay, operator);
    let facts: Vec<Fact> = Provider::<dialog_corpus::Select<'_>>::execute(&view, selector)
        .await?
        .map(|row| row.and_then(|view| view.to_owned()))
        .try_collect()
        .await?;
    let mut found: Vec<String> = facts.iter().map(|fact| fact.the.to_string()).collect();
    found.sort();
    Ok(found)
}

/// Every fact of `of` a read through a stack finds, its relation
/// unbound: the relations, sorted.
async fn stacked<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    of: &Entity,
) -> Result<Vec<String>> {
    let stack = branch.stack().perform(operator).await?;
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
        .map(|row| format!("{:?}", row.get("a")))
        .collect();
    found.sort();
    Ok(found)
}

/// A peer's facts of `doc:9`, `"Z"`, under every laid relation, a
/// stored family and `dialog.notes`, in the primary and in
/// `memory:notes`: no read naming no relation answers one under a relation
/// of the notation's own, whatever its shape, and each still answers the
/// others it covers.
async fn wildcard_shapes_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (repo, branch) = fixture(operator, peer).await?;
    let (mut changes, mut layered) = (Changes::new(), Changes::new());
    let z = Value::String("Z".into());
    for relation in LAID.iter().chain([&DERIVED, &NOTES]) {
        let the: dialog_corpus::Relation = relation.parse()?;
        changes.associate(the.clone(), doc(9), z.clone(), Cardinality::Many);
        layered.associate(the, doc(9), z.clone(), Cardinality::Many);
    }
    // The layer is a tree the peer wrote, which a fact of the primary names.
    layered.associate("doc/layered".parse()?, doc(9), z.clone(), Cardinality::Many);
    let theirs = repo.branch("theirs").open().perform(operator).await?;
    let wrote = arrive(&theirs, operator, layered).await?;
    let one = Cardinality::One;
    changes.associate(
        branch_revision_attr(),
        notes(),
        revision_entity(&wrote),
        one,
    );
    changes.associate(branch_tree_attr(), notes(), tree_value(&wrote.tree), one);
    arrive(&branch, operator, changes).await?;
    let branch = repo.branch("main").open().perform(operator).await?;
    let held = claimed(&branch, operator, Selector::new().the(LAID[0].parse()?)).await?;
    assert!(held.is_empty(), "a read naming the relation: {held:?}");

    let shapes: Vec<(&str, Selector<Constrained>, &[&str])> = vec![
        (
            "an entity",
            Selector::new().of(doc(9)),
            &[NOTES, "doc/forged"],
        ),
        (
            "a value",
            Selector::new().is(z.clone()),
            &[NOTES, "doc/forged"],
        ),
        (
            "the namespace",
            Selector::new().the_starting_with("dialog.n"),
            &[NOTES],
        ),
        (
            "a family",
            Selector::new().the_starting_with("dialog.n.report"),
            &[],
        ),
        (
            "a family's domain",
            Selector::new().the_starting_with("dialog.n.live/"),
            &[],
        ),
        (
            "a shorter prefix",
            Selector::new().the_starting_with("dialog."),
            &[NOTES],
        ),
        (
            "the empty prefix",
            Selector::new().the_starting_with(""),
            &[NOTES, "doc/forged", "doc/title"],
        ),
        (
            "a name",
            Selector::new()
                .of(doc(9))
                .with_name("c0".parse::<dialog_corpus::Symbol>()?),
            &[],
        ),
        (
            "a name shape",
            Selector::new()
                .of(doc(9))
                .with_name_shape(NameShape::Symbol),
            &[NOTES, "doc/forged"],
        ),
        (
            "a range",
            Selector::new()
                .the_at_least("dialog.n")
                .the_less_than("dialog.o"),
            &[NOTES],
        ),
        (
            "a range from below",
            Selector::new().the_at_least("a").of(doc(9)),
            &[NOTES, "doc/forged"],
        ),
    ];
    let mut failures = Vec::new();
    for (shape, selector, kept) in shapes {
        let found = claimed(&branch, operator, selector).await?;
        let laid: Vec<&String> = found.iter().filter(|the| is_own(the)).collect();
        let missing: Vec<&&str> = kept
            .iter()
            .filter(|the| !found.iter().any(|found| found == *the))
            .collect();
        if !laid.is_empty() || !missing.is_empty() {
            failures.push(format!(
                "{shape}: answers {laid:?}, misses {missing:?} of {found:?}"
            ));
        }
    }
    let found = stacked(&branch, operator, &doc(9)).await?;
    if found.iter().any(|the| the.contains("dialog.n.")) {
        failures.push(format!("through a stack: {found:?}"));
    }
    if !found.iter().any(|the| the.contains("doc/layered")) {
        failures.push(format!("the layer is not read: {found:?}"));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_answers_no_peers_laid_fact_through_any_unnamed_selector_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    wildcard_shapes_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_no_peers_laid_fact_through_any_unnamed_selector_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    wildcard_shapes_scenario(&session, &peer).await
}
