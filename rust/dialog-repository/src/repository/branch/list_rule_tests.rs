//! A tuple and a list are two values, so a rule that takes one apart does
//! not take the other, and the two rules are stored apart. Builds of 0.6
//! from before wrote a tuple's pattern under the word a list's has now: a
//! body one of them wrote, as a peer's, is set aside and reported, and
//! `Branch::upgrade_rules` does not install it as the rule it now reads as.
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_corpus::{Changes, Composite, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{AttributeStatement, Cardinality, DeductiveRule, Parameters, Relation, Term};
use ipld_core::ipld::Ipld;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use crate::{Branch, Repository};

use super::rule_layer_tests::{rule_facts, sources};

fn text(value: &str) -> Value {
    Value::String(value.into())
}

/// Where a rule says which of the two it reads.
#[derive(Clone, Copy, Debug)]
enum Said {
    /// In the pattern the value matches.
    Pattern,
    /// In the type the attribute it reads declares.
    Declared,
    /// In the type of the variable the value binds.
    Typed,
}

/// The members a stored type of any value but none names.
const MEMBERS: [&str; 13] = [
    "bytes", "entity", "boolean", "text", "uint", "int", "float", "decimal", "record", "map",
    "tuple", "list", "symbol",
];

const SAID: [Said; 3] = [Said::Pattern, Said::Declared, Said::Typed];

/// `note/heading(this) = h`, where `note/payload` of `this` is a value of
/// `kind`, `tuple`, `list` or, typed, `any`, as `said`: `h` is its first item where a
/// pattern takes it apart, and the value itself where none does.
fn taking(kind: &str, said: Said) -> Result<DeductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |is: serde_json::Value| {
        json!({
            "assert": { "the": { "symbol:": "note/payload" }, "cardinality": "one" },
            "where": { "of": var("this"), "is": is }
        })
    };
    let premise = match said {
        Said::Pattern => read(json!({
            "match": { kind: [var("heading")], "...": { "?": {} } }
        })),
        Said::Declared => json!({
            "assert": { "with": { "payload": {
                "the": "note/payload", "as": format!("composite:{kind}"), "cardinality": "one"
            } } },
            "where": { "this": var("this"), "payload": var("heading") }
        }),
        Said::Typed => {
            let members: serde_json::Map<_, _> = MEMBERS
                .into_iter()
                .filter(|member| kind == "any" || *member == kind)
                .map(|member| (member.to_string(), json!({})))
                .collect();
            read(json!({ "?": { "name": "heading", "type": { "type": members } } }))
        }
    };
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "heading": { "the": "note/heading" } } },
        "when": [premise]
    }))?;
    Ok(descriptor.compile()?)
}

/// The tuple `["a" "b"]` or the list `("a" "b")`, as `kind` says.
fn payload(kind: &str) -> Result<Value> {
    let items = [text("a"), text("b")];
    Ok(Value::Composite(match kind {
        "tuple" => Composite::tuple(items)?,
        _ => Composite::list(items)?,
    }))
}

/// The headings `branch` derives, by entity.
async fn headings<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<(Entity, Value)>> {
    rows(branch, session, "note/heading").await
}

/// What `the` holds on `branch`, by entity.
async fn rows<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<(Entity, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("is".into(), Term::var("is"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": { "is": { "the": the } } }))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut rows: Vec<_> = rows
        .iter()
        .filter_map(|row| Some((row.entity().clone(), row.source().value_of("is")?.clone())))
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(rows)
}

/// Commits `id:tuple`, whose payload is the tuple `["a" "b"]`, and
/// `id:list`, whose payload is the list `("a" "b")`.
async fn seed<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<()> {
    let mut transaction = branch.transaction();
    for (of, is) in [("id:tuple", "tuple"), ("id:list", "list")] {
        transaction = transaction.assert(AttributeStatement {
            the: "note/payload".parse::<Relation>()?,
            of: of.parse()?,
            is: payload(is)?,
            cardinality: Some(Cardinality::One),
        });
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

async fn apart<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (said, kind) in SAID
        .into_iter()
        .flat_map(|said| ["tuple", "list"].map(|kind| (said, kind)))
    {
        assert_ne!(
            taking("tuple", said)?.this(),
            taking("list", said)?.this(),
            "{said:?}"
        );
        let value = match said {
            Said::Pattern => text("a"),
            Said::Declared | Said::Typed => payload(kind)?,
        };
        let taken = (format!("id:{kind}").parse()?, value);
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        seed(&branch, session).await?;
        let rule = taking(kind, said)?;
        branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(session)
            .await?;
        let branch = repo.branch("main").load().perform(session).await?;
        assert_eq!(
            headings(&branch, session).await?,
            vec![taken],
            "{said:?}: a rule over a {kind} takes a {kind} alone"
        );
        let upgraded = branch.upgrade_rules().perform(session).await?;
        assert_eq!(
            upgraded.revision, None,
            "{said:?} {kind}: it is stored as itself"
        );
        assert!(
            upgraded.undecodable.is_empty(),
            "{said:?} {kind}: {upgraded:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_takes_a_tuple_and_a_list_apart_by_two_rules_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    apart(&session, &peer).await
}

/// Native only: there is no filesystem on the web, where
/// `it_takes_a_tuple_and_a_list_apart_by_two_rules_on_a_volatile_branch`
/// pins the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_takes_a_tuple_and_a_list_apart_by_two_rules_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    apart(&session, &peer).await
}

/// `value` with each word for a tuple written as a list's, as a build before
/// wrote it.
fn as_before(value: Ipld) -> Ipld {
    match value {
        Ipld::Map(entries) => Ipld::Map(
            entries
                .into_iter()
                .map(|(key, value)| {
                    let key = match key.as_str() {
                        "tuple" => "list".to_string(),
                        _ => key,
                    };
                    (key, as_before(value))
                })
                .collect(),
        ),
        Ipld::String(word) if word == "composite:tuple" => Ipld::String("composite:list".into()),
        Ipld::List(items) => Ipld::List(items.into_iter().map(as_before).collect()),
        value => value,
    }
}

/// Lands what an install of `rule` writes, under `entity` and with `body` in
/// place of its own, as a peer's facts arrive.
async fn arrives_as<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rule: &DeductiveRule,
    entity: &Entity,
    body: &[u8],
) -> Result<Branch> {
    let scratch = test_repo(session, peer).await;
    let scratch = scratch.branch("main").open().perform(session).await?;
    scratch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let mut changes = Changes::new();
    for fact in rule_facts(&scratch, session, &rule.this()).await? {
        let is = match fact.the == source_attr() {
            true => Value::Bytes(body.to_vec()),
            false => fact.is,
        };
        AttributeStatement {
            the: Relation::from(fact.the),
            of: entity.clone(),
            is,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    let branch = repo.branch("main").open().perform(session).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(branch)
}

async fn arrived<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for said in SAID {
        arrived_saying(session, peer, said)
            .await
            .with_context(|| format!("{said:?}"))?;
    }
    arrived_of_any(session, peer).await
}

/// A rule over any type says `list` too, among every type but a tuple. It
/// reads as the rule it is, over tuples as well, and the upgrade installs
/// it under its own entity.
async fn arrived_of_any<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = taking("any", Said::Typed)?;
    let body: Ipld = serde_ipld_dagcbor::from_slice(&rule.encode())?;
    let body = serde_ipld_dagcbor::to_vec(&as_before(body))?;
    assert_ne!(body, rule.encode(), "a tuple is a type of its own");
    let read = DeductiveRule::decode(&body).map_err(anyhow::Error::msg)?;
    assert_eq!(read.this(), rule.this(), "it reads as any type");

    let repo = test_repo(session, peer).await;
    let seeded = repo.branch("main").open().perform(session).await?;
    seed(&seeded, session).await?;
    let before: Entity = "rule:before".parse()?;
    let branch = arrives_as(&repo, session, peer, &rule, &before, &body).await?;
    assert_eq!(headings(&branch, session).await?, Vec::new());
    let report = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        report.reinstalled,
        vec![(before, rule.this())],
        "{report:?}"
    );
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        headings(&branch, session).await?,
        vec![
            ("id:list".parse()?, payload("list")?),
            ("id:tuple".parse()?, payload("tuple")?),
        ]
    );
    Ok(())
}

async fn arrived_saying<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    said: Said,
) -> Result<()> {
    let rule = taking("tuple", said)?;
    let body: Ipld = serde_ipld_dagcbor::from_slice(&rule.encode())?;
    let body = serde_ipld_dagcbor::to_vec(&as_before(body))?;
    assert_ne!(body, rule.encode(), "the word is in the body");
    let read = DeductiveRule::decode(&body).map_err(anyhow::Error::msg)?;
    assert_eq!(
        read.this(),
        taking("list", said)?.this(),
        "it reads as a list's"
    );

    let repo = test_repo(session, peer).await;
    let seeded = repo.branch("main").open().perform(session).await?;
    seed(&seeded, session).await?;
    let branch = arrives_as(&repo, session, peer, &rule, &rule.this(), &body).await?;
    let before = branch.revision();
    for upgraded in [false, true] {
        if upgraded {
            let report = branch.upgrade_rules().perform(session).await?;
            assert_eq!(report.undecodable, vec![rule.this()], "{report:?}");
            assert!(report.reinstalled.is_empty(), "{report:?}");
            assert_eq!(branch.revision(), before, "nothing is written");
        }
        let branch = repo.branch("main").load().perform(session).await?;
        assert_eq!(
            headings(&branch, session).await?,
            Vec::new(),
            "upgraded {upgraded}: it takes neither value"
        );
        let invalid: Vec<Entity> = rows(&branch, session, "dialog.rule/invalid")
            .await?
            .into_iter()
            .map(|(of, _)| of)
            .collect();
        assert_eq!(invalid, vec![rule.this()], "upgraded {upgraded}: reported");
        assert_eq!(
            sources(&repo, session, &rule.this()).await?,
            vec![Value::Bytes(body.clone())],
            "upgraded {upgraded}: the body is left as it is"
        );
        assert_eq!(
            rows(&branch, session, "note/payload").await?.len(),
            2,
            "upgraded {upgraded}: the facts answer as before"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_a_tuple_a_build_before_wrote_as_a_list_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    arrived(&session, &peer).await
}

/// Native only: there is no filesystem on the web, where
/// `it_sets_aside_a_tuple_a_build_before_wrote_as_a_list_on_a_volatile_branch`
/// pins the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_tuple_a_build_before_wrote_as_a_list_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    arrived(&session, &peer).await
}
