//! A rule set aside is reported under the entity it is stored under,
//! whatever it is set aside for.
//!
//! The engine evaluates a rule concluding two relations as one rule a
//! relation, each with an identity of its own that nothing stores. By the
//! entity a rule is stored under, and by no other, `dialog.rule/error`
//! says why it is set aside and a read reaching it reports it: for each
//! kind of [`RuleError`], of a rule concluding one relation and of one
//! concluding two, on the volatile and the filesystem providers. The same
//! of an entry of a keyed collection is pinned by `typed_recursion_tests`
//! and by `keyed_read_cycle.rs` of `dialog-notation`.
//!
//! [`RuleError`]: crate::RuleError

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Change, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::{DeduceDescriptor, DeductiveRuleDescriptor};
use dialog_query::types::{Any, Scalar};
use dialog_query::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term, TypeError, the,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, hide_from_analysis, test_repo};
use crate::{Branch, Entry};

/// Every kind of `RuleError`, by its code.
const KINDS: [&str; 14] = [
    "older",
    "newer",
    "forged",
    "undecodable",
    "ill-typed",
    "reserved",
    "channel-conclusion",
    "placed",
    "needs",
    "needs-unread",
    "needs-unlisted",
    "cycle",
    "reads-itself",
    "typed-recursion",
];

/// What the rules set aside conclude: the first alone, or both.
const HEADS: [&str; 2] = ["z/a", "z/b"];

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of `the` as `kind` of `?this`, its value `is`.
fn premise(the: &str, kind: &str, is: Json) -> Json {
    json!({
        "assert": { "with": { "value": { "the": the, "as": kind } } },
        "where": { "this": var("this"), "value": is }
    })
}

/// The first `heads` of `z/a` and `z/b`, from `x/a` and `x/b`.
fn descriptor(heads: usize) -> Json {
    let mut with = serde_json::Map::new();
    let mut when = Vec::new();
    for (head, from) in HEADS.into_iter().zip(["x/a", "x/b"]).take(heads) {
        let name = &head[2..];
        with.insert(name.into(), json!({ "the": head, "as": "text:" }));
        when.push(premise(from, "text:", var(name)));
    }
    json!({ "deduce": { "with": with }, "when": when })
}

fn compile(descriptor: Json) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(descriptor)?;
    Ok(descriptor.compile()?)
}

/// `to` as `to_kind`, from `from` read as `from_kind`.
fn relay(to: Json, from: &str, from_kind: &str) -> Result<DeductiveRule> {
    compile(json!({
        "deduce": { "with": { "v": to } },
        "when": [premise(from, from_kind, var("v"))]
    }))
}

/// Land `rules` on `branch` as a peer's data arrives.
async fn plant<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: Vec<DeductiveRule>,
) -> Result<()> {
    let mut changes = Changes::new();
    for rule in rules {
        rule.assert(&mut changes);
    }
    arrive(branch, session, changes).await?;
    Ok(())
}

/// Land `body` as a peer's data arrives, stored under `rule` as one
/// deriving the first `heads` relations.
async fn plant_body<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
    body: Vec<u8>,
    heads: usize,
) -> Result<()> {
    let mut changes = Changes::new();
    let mut fact = |the: &str, is: Value| -> Result<()> {
        changes.associate(the.parse()?, rule.clone(), is, Cardinality::Many);
        Ok(())
    };
    fact("dialog.rule/source", Value::Bytes(body))?;
    for head in HEADS.into_iter().take(heads) {
        fact(
            "dialog.rule/derives",
            Value::Entity(format!("on:{head}").parse()?),
        )?;
    }
    arrive(branch, session, changes).await?;
    Ok(())
}

/// Land on `branch`, as a peer's data arrives, a rule concluding `heads`
/// relations that is set aside for `kind`, after what it takes beside it.
/// The entity it is stored under.
async fn plant_set_aside<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    kind: &str,
    heads: usize,
) -> Result<Entity> {
    let mut rule = descriptor(heads);
    let raw: Entity = format!("rule:{kind}").parse()?;
    let body = match kind {
        "older" => Some(serde_ipld_dagcbor::to_vec(
            &json!({ "format": 3, "rule": rule }),
        )?),
        "newer" => Some(serde_ipld_dagcbor::to_vec(&json!({ "format": 99 }))?),
        "forged" => Some(compile(rule.clone())?.encode()),
        "undecodable" => Some(vec![0xff, 0x00]),
        "ill-typed" => {
            rule["deduce"]["with"]["a"]["as"] = json!("integer:");
            Some(serde_ipld_dagcbor::to_vec(
                &json!({ "format": 4, "rule": rule }),
            )?)
        }
        _ => None,
    };
    if let Some(body) = body {
        plant_body(branch, session, &raw, body, heads).await?;
        return Ok(raw);
    }
    let needed = || vec!["q/d".to_string()];
    let untyped = |the: &str| json!({ "the": the });
    match kind {
        "reserved" => rule["deduce"]["with"]["a"]["the"] = json!("dialog.rule/invalid"),
        "channel-conclusion" => rule["deduce"]["with"]["a"]["in"] = json!("channel:"),
        // The head's own value, a text, which is no layer.
        "placed" => rule["deduce"]["with"]["a"]["in"] = var("a"),
        "needs" | "needs-unlisted" => {
            if let Some(when) = rule["when"].as_array_mut() {
                when.push(premise("q/d", "text:", json!({ "?": {} })));
            }
        }
        "cycle" | "reads-itself" => {
            rule["unless"] = json!([premise("w/q", "text:", json!({ "?": {} }))]);
            if kind == "reads-itself" {
                hide_from_analysis(branch, "w/q");
            }
            let closing = relay(json!({ "the": "w/q", "as": "text:" }), "z/a", "text:")?;
            plant(branch, session, vec![closing]).await?;
        }
        "typed-recursion" => {
            let integer = json!({ "the": "z/a", "as": "integer:" });
            let itself = compile(json!({
                "deduce": { "with": { "v": untyped("z/a") } },
                "when": [{
                    "assert": { "with": { "value": untyped("z/a") } },
                    "where": { "this": var("this"), "value": var("v") }
                }]
            }))?;
            let rules = vec![relay(integer, "x/n", "integer:")?, itself];
            plant(branch, session, rules).await?;
        }
        "needs-unread" => {}
        other => anyhow::bail!("no rule is set aside for {other}"),
    }
    let mut rule = compile(rule)?;
    if kind.starts_with("needs") {
        rule = rule.needing(needed())?;
    }
    if kind != "needs-unlisted" {
        plant(branch, session, vec![rule.clone()]).await?;
        return Ok(rule.this());
    }
    // All of the rule but the fact that lists it as reading `q/d`.
    plant(
        branch,
        session,
        vec![relay(
            json!({ "the": "q/d", "as": "text:" }),
            "x/a",
            "text:",
        )?],
    )
    .await?;
    let mut every = Changes::new();
    rule.clone().assert(&mut every);
    let unlisted = Value::Entity("on:q/d".parse()?);
    let mut changes = Changes::new();
    for (of, the, change) in every.iter() {
        let Change::Assert(is, cardinality) = change else {
            anyhow::bail!("a rule is written by assertions: {change:?}");
        };
        if the.to_string() != "dialog.rule/reads" || *is != unlisted {
            changes.associate(the.clone(), of.clone(), is.clone(), *cardinality);
        }
    }
    arrive(branch, session, changes).await?;
    Ok(rule.this())
}

/// What `branch` answers for `the` as `kind`, of `of` or of every entity,
/// and the rules the read reports left out.
async fn read<S: PeerSpace, T: Scalar + Ord>(
    branch: &Branch,
    session: &Peer<S, Session>,
    (the, kind): (&str, &str),
    of: Option<&Entity>,
) -> Result<(Vec<(Entity, T)>, Vec<(Entity, &'static str)>)> {
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": { "value": { "the": the, "as": kind } } }))?;
    let mut terms = Parameters::new();
    let this = match of {
        Some(of) => Term::<Any>::constant(of.clone()),
        None => Term::<Any>::var("this"),
    };
    terms.insert("this".to_string(), this);
    terms.insert("value".to_string(), Term::<Any>::var("value"));
    let (rows, report) = branch
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(session)
        .try_report()
        .await?;
    let mut answered: Vec<(Entity, T)> = rows
        .iter()
        .map(|row| Ok((row.get::<Entity>("this")?, row.get::<T>("value")?)))
        .collect::<Result<_>>()?;
    answered.sort();
    let mut left_out: Vec<(Entity, &'static str)> = report
        .entries()
        .into_iter()
        .filter_map(|entry| match entry {
            Entry::RuleSkipped { rule, reason, .. } => Some((rule, reason.code())),
            _ => None,
        })
        .collect();
    left_out.sort();
    left_out.dedup();
    Ok((answered, left_out))
}

/// Beside a sound rule, a rule set aside for each kind of reason, of one
/// head and of two: each is answered with its reason by the entity it is
/// stored under and by no other, asked of every rule and of that one; each
/// read that reaches it reports it so; and the sound rule answers.
async fn identity_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let alice: Entity = "id:alice".parse()?;
    let mut wrong = Vec::new();
    for kind in KINDS {
        for heads in [1, 2] {
            let name = format!("{kind}-{heads}");
            let branch = repo.branch(name.as_str()).open().perform(session).await?;
            branch
                .transaction()
                .assert(the!("x/a").of(alice.clone()).is("one".to_string()))
                .assert(the!("x/b").of(alice.clone()).is("two".to_string()))
                .assert(the!("x/n").of(alice.clone()).is(1i64))
                .assert(relay(
                    json!({ "the": "z/sound", "as": "text:" }),
                    "x/a",
                    "text:",
                )?)
                .commit()
                .publish()
                .perform(session)
                .await?;
            let rule = plant_set_aside(&branch, session, kind, heads).await?;
            let revision = branch.revision();

            // The reads come first: one of them has to go round a cycle the
            // analysis does not see before the rule is set aside for it.
            for head in HEADS.into_iter().take(heads) {
                if kind == "reserved" && head == "z/a" {
                    continue;
                }
                let (answers, left_out) =
                    read::<_, String>(&branch, session, (head, "text:"), None).await?;
                // The cycle is of `z/a`, so the rule still concludes `z/b`.
                if kind == "typed-recursion" && head == "z/b" {
                    assert_eq!(answers, vec![(alice.clone(), "two".to_string())], "{name}");
                    assert!(left_out.is_empty(), "{name}: {left_out:?}");
                } else if left_out != [(rule.clone(), kind)] {
                    wrong.push(format!("{name}: a read of {head} reports {left_out:?}"));
                }
            }
            for of in [None, Some(&rule)] {
                let error = ("dialog.rule/error", "text:");
                let (errors, _) = read::<_, String>(&branch, session, error, of).await?;
                let named: Vec<(Entity, &str)> = errors
                    .iter()
                    .map(|(of, why)| (of.clone(), why.split(':').next().unwrap_or_default()))
                    .collect();
                if named != [(rule.clone(), kind)] {
                    wrong.push(format!("{name}: errors of {of:?} are {errors:?}"));
                }
            }
            let sound = ("z/sound", "text:");
            let (answers, left_out) = read::<_, String>(&branch, session, sound, None).await?;
            assert_eq!(answers, vec![(alice.clone(), "one".to_string())], "{name}");
            assert!(left_out.is_empty(), "{name}: {left_out:?}");
            assert_eq!(branch.revision(), revision, "{name}: a read writes nothing");
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_reports_a_rule_set_aside_as_it_is_stored_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    identity_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_reports_a_rule_set_aside_as_it_is_stored_on_a_volatile_branch` pins
/// the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reports_a_rule_set_aside_as_it_is_stored_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    identity_scenario(&session, &peer).await
}

/// A rule a peer stored that ties a variable to a number its read does not
/// hold, `1.5` to a natural, is set aside as one that does not type, and
/// concludes nothing (#1758): it concluded `1` of every subject that holds
/// `1` or `1.5`. A sound rule of the same relation answers beside it.
#[dialog_common::test]
async fn it_sets_aside_a_rule_that_ties_a_natural_to_a_fraction() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let alice: Entity = "id:alice".parse()?;
    branch
        .transaction()
        .assert(the!("x/n").of(alice.clone()).is(1.5))
        .assert(the!("x/a").of(alice.clone()).is("one".to_string()))
        .assert(relay(
            json!({ "the": "z/a", "as": "text:" }),
            "x/a",
            "text:",
        )?)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    let body = json!({
        "deduce": { "with": { "a": { "the": "z/a", "as": "natural:" } } },
        "when": [
            premise("x/n", "natural:", var("a")),
            { "assert": "==", "where": { "this": var("a"), "is": 1.5 } }
        ]
    });
    assert!(
        compile(body.clone()).is_err(),
        "it is refused where it is made"
    );
    let rule: Entity = "rule:fraction".parse()?;
    let stored = serde_ipld_dagcbor::to_vec(&json!({ "format": 4, "rule": body }))?;
    plant_body(&branch, &session, &rule, stored, 1).await?;

    let (whole, left_out) = read::<_, u64>(&branch, &session, ("z/a", "natural:"), None).await?;
    assert_eq!(whole, []);
    assert_eq!(left_out, [(rule.clone(), "ill-typed")]);
    let (text, _) = read::<_, String>(&branch, &session, ("z/a", "text:"), None).await?;
    assert_eq!(text, [(alice, "one".to_string())]);
    let why = ("dialog.rule/invalid", "text:");
    let (invalid, _) = read::<_, String>(&branch, &session, why, Some(&rule)).await?;
    assert_eq!(invalid.len(), 1, "{invalid:?}");
    assert!(invalid[0].1.contains("holds no 1.5"), "{invalid:?}");
    // An upgrade leaves it as it is, and lists it.
    let upgraded = branch.upgrade_rules().perform(&session).await?;
    assert_eq!(upgraded.undecodable, [rule]);
    Ok(())
}

/// How a rule reads a nickname and an email in one layer, each where it may
/// be missing, with no premise that says the layer.
#[derive(Clone, Copy, Debug)]
enum Shared {
    /// The layer is a variable of the rule.
    Named,
    /// The layer is left out.
    LeftOut,
    /// It is left out of what must not be there: who has one of the two was
    /// taken for one who is not.
    Negated,
}

/// A rule that reads the two as `shared` says.
fn sharing_a_layer(shared: Shared) -> Json {
    let field = |the: &str| json!({ "the": the, "as": "text:", "optional": true, "in": var("at") });
    let mut person = json!({
        "assert": {
            "with": {
                "name": { "the": "x/a", "as": "text:" },
                "nick": field("x/nick"),
                "email": field("x/email")
            }
        },
        "where": {
            "this": var("this"),
            "name": var("a"),
            "nick": var("nick"),
            "email": var("email")
        }
    });
    let conclusion = json!({ "with": { "a": { "the": "z/a", "as": "text:" } } });
    if let Shared::Negated = shared {
        return json!({
            "deduce": conclusion,
            "when": [
                premise("x/a", "text:", var("a")),
                premise("x/said", "text:", var("nick")),
                premise("x/sent", "text:", var("email"))
            ],
            "unless": [person]
        });
    }
    if let Shared::Named = shared {
        person["where"]["at"] = var("layer");
    }
    let kept = |source: &str, is: &str| {
        json!({ "assert": "coalesce", "where": {
            "source": var(source), "fallback": "none", "is": var(is)
        } })
    };
    json!({ "deduce": conclusion, "when": [person, kept("nick", "x"), kept("email", "y")] })
}

/// A rule a peer stored in which two reads of what may be missing share a
/// layer nothing else says is set aside, and says so (#1929). The branch
/// that pulls it opens, commits and answers a sound rule of the same relation
/// beside it. Release 0.5.0 stored such a rule as it is spelled here.
async fn sharing_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for shared in [Shared::Named, Shared::LeftOut, Shared::Negated] {
        sharing(session, peer, shared).await?;
    }
    Ok(())
}

async fn sharing<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    shared: Shared,
) -> Result<()> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(sharing_a_layer(shared))?;
    let named = match shared {
        Shared::Named => "layer",
        Shared::LeftOut | Shared::Negated => "at",
    };
    let refused = descriptor.compile();
    assert!(
        matches!(&refused, Err(TypeError::Unsettled(why))
            if why.names == [named] && why.first == "x/email" && why.second == "x/nick"),
        "{shared:?}: {refused:?}"
    );
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let alice: Entity = "id:alice".parse()?;
    branch
        .transaction()
        .assert(the!("x/b").of(alice.clone()).is("one".to_string()))
        .assert(relay(
            json!({ "the": "z/a", "as": "text:" }),
            "x/b",
            "text:",
        )?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let rule: Entity = "rule:shared".parse()?;
    let stored =
        serde_ipld_dagcbor::to_vec(&json!({ "format": 4, "rule": sharing_a_layer(shared) }))?;
    let theirs = repo.branch("theirs").open().perform(session).await?;
    plant_body(&theirs, session, &rule, stored, 1).await?;
    branch
        .pull(crate::Download::MinimalRanges)
        .from(&theirs)
        .perform(session)
        .await?;

    let branch = repo.branch("main").load().perform(session).await?;
    branch
        .transaction()
        .assert(the!("x/a").of(alice.clone()).is("two".to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let (answers, left_out) = read::<_, String>(&branch, session, ("z/a", "text:"), None).await?;
    assert_eq!(answers, [(alice, "one".to_string())]);
    assert_eq!(left_out, [(rule.clone(), "ill-typed")]);
    let why = ("dialog.rule/invalid", "text:");
    let (invalid, _) = read::<_, String>(&branch, session, why, Some(&rule)).await?;
    assert_eq!(invalid.len(), 1, "{invalid:?}");
    assert!(
        invalid[0]
            .1
            .contains("only the reads of x/email and of x/nick"),
        "{invalid:?}"
    );
    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(upgraded.undecodable, [rule]);
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_a_rule_whose_optional_reads_share_a_layer() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    sharing_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_sets_aside_a_rule_whose_optional_reads_share_a_layer` pins the same
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_rule_whose_optional_reads_share_a_layer_on_a_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    sharing_scenario(&session, &peer).await
}

/// A rule that writes 2 into a keyed collection, at a key that is an entity.
fn keyed_by_an_entity() -> Json {
    json!({
        "deduce": [{
            "attribute": { "the": { "domain": "z.count", "keyed": "dictionary" }, "as": "natural:" },
            "of": var("this"),
            "is": 2,
            "key": var("k")
        }],
        "when": [premise("x/kind", "entity:", var("k"))]
    })
}

/// A rule a peer stored that writes an entry at a key that is no text is set
/// aside, and says so (#2112). It was accepted, and then every read of the
/// collection failed, of the facts stored in it before too.
async fn keyed_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let descriptor: DeduceDescriptor = serde_json::from_value(keyed_by_an_entity())?;
    let refused = descriptor.compile();
    assert!(
        matches!(&refused, Err(TypeError::HeadField { variable, .. }) if variable == "k"),
        "{refused:?}"
    );
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let alice: Entity = "id:alice".parse()?;
    let sound: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": { "domain": "z.count", "keyed": "dictionary" }, "as": "natural:" },
            "of": var("this"),
            "is": 3,
            "key": "ruled"
        }],
        "when": [premise("x/a", "text:", var("a"))]
    }))?;
    branch
        .transaction()
        .assert(the!("z.count/stored").of(alice.clone()).is(1u64))
        .assert(the!("x/a").of(alice.clone()).is("one".to_string()))
        .assert(sound.compile()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let rule: Entity = "rule:keyed".parse()?;
    let stored = serde_ipld_dagcbor::to_vec(&json!({ "format": 6, "rule": keyed_by_an_entity() }))?;
    let mut changes = Changes::new();
    for (the, is) in [
        ("dialog.rule/source", Value::Bytes(stored)),
        (
            "dialog.rule/derives",
            Value::Entity("on:z.count/_symbol".parse()?),
        ),
    ] {
        changes.associate(the.parse()?, rule.clone(), is, Cardinality::Many);
    }
    arrive(&branch, session, changes).await?;

    let branch = repo.branch("main").load().perform(session).await?;
    branch
        .transaction()
        .assert(the!("x/kind").of(alice.clone()).is(alice.clone()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let all: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "count": { "the": { "domain": "z.count", "keyed": "dictionary" }, "as": "natural:" } }
    }))?;
    let mut terms = Parameters::new();
    for name in ["this", "count", "count/key"] {
        terms.insert(name.into(), Term::<Any>::var(name));
    }
    let query = ConceptQuery {
        predicate: all,
        terms,
    };
    let (rows, _) = branch
        .query()
        .select(query)
        .perform(session)
        .try_report()
        .await?;
    let mut entries: Vec<(String, u64)> = rows
        .iter()
        .map(|row| Ok((row.get::<String>("count/key")?, row.get::<u64>("count")?)))
        .collect::<Result<_>>()?;
    entries.sort();
    assert_eq!(
        entries,
        [("ruled".to_string(), 3), ("stored".to_string(), 1)],
        "what the sound rule concludes, and the fact"
    );
    let stored = ("z.count/stored", "natural:");
    let (answers, _) = read::<_, u64>(&branch, session, stored, None).await?;
    assert_eq!(answers, [(alice.clone(), 1)]);
    let (names, _) = read::<_, String>(&branch, session, ("x/a", "text:"), None).await?;
    assert_eq!(names, [(alice, "one".to_string())]);
    let why = ("dialog.rule/invalid", "text:");
    let (invalid, _) = read::<_, String>(&branch, session, why, Some(&rule)).await?;
    assert_eq!(invalid.len(), 1, "{invalid:?}");
    assert!(invalid[0].1.contains("a name is text"), "{invalid:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_a_rule_whose_key_is_no_text() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    keyed_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_sets_aside_a_rule_whose_key_is_no_text` pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_rule_whose_key_is_no_text_on_a_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    keyed_scenario(&session, &peer).await
}
