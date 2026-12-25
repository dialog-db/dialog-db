//! Review probes for port A, fix rounds 7 and 8 (`wip/m1-port-a-cloud`,
//! 950d3b614..5e8136a1e).
//!
//! - f137c4f1d: a read naming no relation whose attribute range lies
//!   wholly below or above `dialog.n` skips the per-row filter that hides
//!   a peer's stored fact under a relation only the notation lays. Every
//!   range around the namespace's edges, with and without an entity, a
//!   value and a prefix beside it, still answers no laid fact, and still
//!   answers the facts under a stored family (`dialog.n.c`), under
//!   `dialog.notes`, and under relations on either side of the namespace.
//! - 5e8136a1e: a commit writing a value that is not bytes under
//!   `dialog.rule/source` is refused as a write into what Dialog-DB keeps,
//!   `CommitError::Fact(ReservedRelation)`, whatever the value, a valid
//!   rule as its JSON text included, and writes nothing; bytes that are no
//!   rule's body stay `CommitError::InvalidRule`.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    Cardinality, Change, Changes, Entity, Fact, Instruction, Selector, Statement as _, Update as _,
    Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::DeductiveRule;
use dialog_query::notation::is_own;
use futures_util::{StreamExt as _, TryStreamExt as _};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::repository::branch::session::{QueryEnv, QueryLayer};
use crate::repository::source::Source;
use crate::{Branch, CommitError};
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
    "dialog.n.all/x",
    "dialog.n/x",
    "dialog.n.zzz/x",
];

/// A concept's derived field: a family of stored rules, under which a
/// stored fact answers nothing either (#1055).
const DERIVED: &str = "dialog.n.c.aaaaaaaaaaaaaaaaaaaaaaaaaa/title";

/// A relation that shares `dialog.n`'s first bytes and is no notation's.
const NOTES: &str = "dialog.notes/x";

/// A relation that sorts below the namespace.
const BELOW: &str = "app.z/x";

/// A relation that sorts above the namespace.
const ABOVE: &str = "doc/forged";

fn doc(n: u32) -> Entity {
    format!("doc:{n}").parse().expect("an entity")
}

/// What `selector` finds through one query's environment over `branch`,
/// the read every select, premise and rule body makes: the relations,
/// sorted.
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

/// A peer's facts of `doc:9`, `"Z"`, under every laid relation, a stored
/// family, `dialog.notes`, and a relation below and above the namespace:
/// each range shape naming no relation answers exactly the non-laid
/// facts it covers.
async fn range_edges_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let z = Value::String("Z".into());
    let mut changes = Changes::new();
    let every: Vec<&str> = LAID
        .iter()
        .copied()
        .chain([DERIVED, NOTES, BELOW, ABOVE])
        .collect();
    for relation in &every {
        let the: dialog_corpus::Relation = relation.parse()?;
        changes.associate(the, doc(9), z.clone(), Cardinality::Many);
    }
    arrive(&branch, operator, changes).await?;
    let branch = repo.branch("main").open().perform(operator).await?;

    // Each shape, and the relations among `every` it covers by its
    // attribute bounds alone (the reference: bytes compared by hand).
    type Bounds = (Option<(&'static str, bool)>, Option<(&'static str, bool)>);
    let shapes: Vec<(&str, Bounds)> = vec![
        (
            "below the namespace, exclusive",
            (None, Some(("dialog.n", false))),
        ),
        (
            "up to the namespace, inclusive",
            (None, Some(("dialog.n", true))),
        ),
        ("up to a laid relation", (None, Some(("dialog.n/x", true)))),
        (
            "up to just past the namespace",
            (None, Some(("dialog.n.", false))),
        ),
        ("up to dialog.m", (None, Some(("dialog.m", true)))),
        (
            "from above the namespace",
            (Some(("dialog.o", false)), None),
        ),
        (
            "from just above, exclusive",
            (Some(("dialog.n", false)), None),
        ),
        ("from a laid family", (Some(("dialog.n.d", true)), None)),
        ("from dialog.n0", (Some(("dialog.n0", true)), None)),
        ("from dialog.n~", (Some(("dialog.n~", false)), None)),
        ("from dialog.na", (Some(("dialog.na", true)), None)),
        (
            "across the namespace",
            (Some(("dialog.m", true)), Some(("dialog.n.c~", true))),
        ),
        (
            "pinned to one laid relation",
            (
                Some(("dialog.n.report.qabc123/c0", true)),
                Some(("dialog.n.report.qabc123/c0", true)),
            ),
        ),
        (
            "inside the stored family",
            (Some(("dialog.n.c", true)), Some(("dialog.n.c~", true))),
        ),
        (
            "wholly above",
            (Some(("dialog.o", true)), Some(("zzz", true))),
        ),
        (
            "wholly below",
            (Some(("a", true)), Some(("dialog.m~", true))),
        ),
    ];
    let mut failures = Vec::new();
    for (shape, (lower, upper)) in shapes {
        let covers = |the: &str| {
            lower.is_none_or(|(bound, inclusive)| {
                the.as_bytes() > bound.as_bytes() || (inclusive && the == bound)
            }) && upper.is_none_or(|(bound, inclusive)| {
                the.as_bytes() < bound.as_bytes() || (inclusive && the == bound)
            })
        };
        let mut expected: Vec<String> = every
            .iter()
            .filter(|the| covers(the) && !is_own(the))
            .map(ToString::to_string)
            .collect();
        expected.sort();
        let bounded = |selector: Selector<Constrained>| {
            let selector = match lower {
                Some((bound, true)) => selector.the_at_least(bound),
                Some((bound, false)) => selector.the_greater_than(bound),
                None => selector,
            };
            match upper {
                Some((bound, true)) => selector.the_at_most(bound),
                Some((bound, false)) => selector.the_less_than(bound),
                None => selector,
            }
        };
        for (beside, selector) in [
            ("an entity", bounded(Selector::new().of(doc(9)))),
            ("a value", bounded(Selector::new().is(z.clone()))),
        ] {
            let found = claimed(&branch, operator, selector).await?;
            if found != expected {
                failures.push(format!(
                    "{shape}, beside {beside}: answers {found:?}, expected {expected:?}"
                ));
            }
        }
    }
    // A prefix beside a range: the prefix reaches the namespace, the
    // range does not, and the other way round.
    for (shape, selector, expected) in [
        (
            "prefix dialog., range from dialog.n.d",
            Selector::new()
                .of(doc(9))
                .the_starting_with("dialog.")
                .the_at_least("dialog.n.d"),
            vec![NOTES],
        ),
        (
            "prefix dialog.n, range below it",
            Selector::new()
                .of(doc(9))
                .the_starting_with("dialog.n")
                .the_less_than("dialog.n"),
            vec![],
        ),
    ] {
        let found = claimed(&branch, operator, selector).await?;
        if found != expected {
            failures.push(format!("{shape}: answers {found:?}, expected {expected:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_answers_no_peers_laid_fact_through_a_range_at_the_namespaces_edges_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    range_edges_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_no_peers_laid_fact_through_a_range_at_the_namespaces_edges_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    range_edges_scenario(&session, &peer).await
}

/// A valid deduction, `xyz.t/copy` from `xyz.t/name`.
fn valid_rule() -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": "xyz.t/copy", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "title": { "the": "xyz.t/name", "as": "text:" } } },
            "where": { "this": var("this"), "title": var("text") }
        }]
    }))?)
}

/// A valid rule's body, as the bytes the engine stores under
/// `dialog.rule/source`, and the rule's entity.
fn valid_body() -> Result<(Entity, Vec<u8>)> {
    let mut changes = Changes::new();
    valid_rule()?.assert(&mut changes);
    changes
        .iter()
        .find_map(|(of, the, change)| match change {
            Change::Assert(Value::Bytes(bytes), _) if the.to_string() == "dialog.rule/source" => {
                Some((of.clone(), bytes.clone()))
            }
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("a rule's assert writes its body"))
}

/// A commit of `value` under `dialog.rule/source` of `of`, through
/// `Branch::transaction().integrate`, as an application writes facts:
/// what the commit answers, and whether the branch moved.
async fn committed_body<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    of: &Entity,
    value: Value,
) -> Result<(Result<(), CommitError>, bool)> {
    let before = branch.revision();
    let fact = Fact {
        the: "dialog.rule/source".parse()?,
        of: of.clone(),
        is: value,
    };
    let committed = branch
        .transaction()
        .integrate(
            [Instruction::Assert(fact, Cardinality::Many)]
                .into_iter()
                .collect::<Changes>(),
        )
        .commit()
        .publish()
        .perform(operator)
        .await
        .map(|_| ());
    Ok((committed, branch.revision() != before))
}

/// Every value that is not bytes, a valid rule's JSON text among them,
/// is refused under `dialog.rule/source` as a write into what Dialog-DB
/// keeps, and nothing is written; bytes that are no rule's body are
/// refused as no rule; a valid body as bytes is refused as a write into
/// what Dialog-DB keeps, the API's install being the engine's own (R39).
async fn rule_body_commit_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let (rule, body) = valid_body()?;
    let text = serde_json::to_string(&valid_rule()?)?;
    let target: Entity = "rule:1".parse()?;
    for (said, value) in [
        ("a valid rule as its JSON text", Value::String(text.clone())),
        ("text that is no body", Value::String("not a rule".into())),
        ("an integer", Value::SignedInt(7)),
        ("a boolean", Value::Boolean(true)),
        ("an entity", Value::Entity(doc(1))),
    ] {
        for of in [&rule, &target] {
            let (committed, moved) = committed_body(&branch, operator, of, value.clone()).await?;
            assert!(
                matches!(
                    &committed,
                    Err(CommitError::Fact(
                        dialog_corpus::DialogCorpusError::ReservedRelation(_)
                    ))
                ),
                "{said} of {of}: {committed:?}"
            );
            assert!(!moved, "{said} of {of}: the branch moved");
            let held = claimed(
                &branch,
                operator,
                Selector::new()
                    .the("dialog.rule/source".parse()?)
                    .of(of.clone()),
            )
            .await?;
            assert!(held.is_empty(), "{said} of {of}: {held:?}");
        }
    }
    let (committed, moved) = committed_body(
        &branch,
        operator,
        &target,
        Value::Bytes(b"not a rule".to_vec()),
    )
    .await?;
    assert!(
        matches!(&committed, Err(CommitError::InvalidRule { rule, .. }) if *rule == target),
        "bytes that are no body: {committed:?}"
    );
    assert!(!moved, "bytes that are no body: the branch moved");
    // A valid body as bytes, written as an application's fact, is
    // refused too: a rule's storage is the engine's to write (R39).
    let (committed, moved) = committed_body(&branch, operator, &rule, Value::Bytes(body)).await?;
    assert!(
        matches!(
            &committed,
            Err(CommitError::Fact(
                dialog_corpus::DialogCorpusError::ReservedRelation(said)
            )) if said == "dialog.rule/source"
        ),
        "a valid body as bytes: {committed:?}"
    );
    assert!(!moved, "a valid body as bytes: the branch moved");
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_non_bytes_rule_body_as_reserved_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    rule_body_commit_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_non_bytes_rule_body_as_reserved_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    rule_body_commit_scenario(&session, &peer).await
}
