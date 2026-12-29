//! A keyed collection answers what its rules derive when a rule that
//! waits also concludes one of its keys as a relation (#1297). Before, the
//! first read of the collection lost the derived entry and set aside a
//! rule of it as reading itself. The entry and the relation are one fact
//! (#1082), so what the waiting rule concludes is an entry too once it is in
//! force, and it is refused where its type is not that of the cycle the
//! entry is on.
//!
//! The rules are committed in every order and arrive as a peer's; the
//! collection is read anew and by a subscription, with the waiting rule
//! waiting and with it in force. On the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result, ensure};
use dialog_corpus::{Changes, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::session::ProgramAnalysis;
use dialog_query::{ConceptDescriptor, DeductiveRule, Premise, Proposition};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError, Download, RuleError};

/// The rules of the issue, the last waiting for nothing, as 0.5.0 stored them,
/// captured from that release: the entity, `dialog.rule/conclusion`,
/// `dialog.rule/derives`, `dialog.rule/reads` and the body.
const STORED_BY_0_5: [[&str; 5]; 4] = [
    [
        "rule:B6AotYfHi1uiMJ9LMfeQCK4GqYJiZ4dwjr7cN1ewDgim",
        "concept:9XDYGjxMnHGbij2DnkJDC3NTUoXd5PnMpEDg3yjFhb2b",
        "on:x/v",
        "on:x/n",
        "a26472756c65a2647768656e81a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a362617368696e74656765723a6374686563782f6e647069636b64616c6c3a66646564756365a16477697468a1627e30a362617368696e74656765723a6374686563782f76647069636b64616c6c3a66666f726d617403",
    ],
    [
        "rule:6iZ7WUSb5muooTvvqyy8fhfeHwQ6FMz7yXTfEbemjrrt",
        "concept:8nyKN9gpJLDyXHLbwAq48ZG3F1brbXQ9c1jnz5NiXHVv",
        "on:k.d/_symbol",
        "on:x/v",
        "a26472756c65a2647768656e82a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a362617368696e74656765723a6374686563782f76647069636b64616c6c3aa2657768657265a2626973a165746578743a61636474686973a1613fa1646e616d65667e302f6b657966617373657274623d3d66646564756365a16477697468a1627e30a362617368696e74656765723a63746865a2656b657965646a64696374696f6e61727966646f6d61696e636b2e64647069636b64616c6c3a66666f726d617403",
    ],
    [
        "rule:CUAQv7bzqaF7uQmMimhE7qgnmBh46fJZbwxJxEErTs6N",
        "concept:9XDYGjxMnHGbij2DnkJDC3NTUoXd5PnMpEDg3yjFhb2b",
        "on:x/v",
        "on:k.d/c",
        "a26472756c65a2647768656e81a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a362617368696e74656765723a63746865656b2e642f63647069636b64616c6c3a66646564756365a16477697468a1627e30a362617368696e74656765723a6374686563782f76647069636b64616c6c3a66666f726d617403",
    ],
    [
        "rule:E2oz5KvyTebH99QrYUJ7PteMbStxy9HuFG1vQs5F6egC",
        "concept:2uhEjKJTRijjwzfnZCDceCFTM7AcRiVqKhzyCm6DPynC",
        "on:k.d/c",
        "on:x/s",
        "a26472756c65a2647768656e81a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a362617365746578743a6374686563782f73647069636b64616c6c3a66646564756365a16477697468a1627e30a362617365746578743a63746865656b2e642f63647069636b64616c6c3a66666f726d617403",
    ],
];

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn relation(the: &str, kind: &str) -> Json {
    json!({ "with": { "v": { "the": the, "as": kind, "cardinality": "many" } } })
}

fn collection(kind: &str) -> Json {
    json!({ "with": { "v": {
        "the": { "domain": "k.d", "keyed": "dictionary" },
        "as": kind,
        "cardinality": "many"
    } } })
}

fn rule(head: Json, when: Json) -> Result<DeductiveRule> {
    let rule = json!({ "deduce": head, "when": when });
    Ok(serde_json::from_value::<DeductiveRuleDescriptor>(rule)?.compile()?)
}

/// The rules of the issue: `x/v` from `x/n`, the entry `"c"` of `k.d` from
/// `x/v`, `x/v` from `k.d/c` read as a relation, and `k.d/c` as a `kind`
/// from `own`, waiting for `q/d`.
fn rules(kind: &str, own: &str) -> Result<[DeductiveRule; 4]> {
    let bound = json!({ "this": var("this"), "v": var("v") });
    Ok([
        rule(
            relation("x/v", "integer:"),
            json!([{ "assert": relation("x/n", "integer:"), "where": bound }]),
        )?,
        rule(
            collection("integer:"),
            json!([
                { "assert": relation("x/v", "integer:"), "where": bound },
                { "assert": "==", "where": { "this": var("v/key"), "is": "c" } }
            ]),
        )?,
        rule(
            relation("x/v", "integer:"),
            json!([{
                "assert": { "the": { "symbol:": "k.d/c" }, "cardinality": "many" },
                "where": {
                    "of": var("this"),
                    "is": { "?": { "name": "v", "type": { "type": { "int": {} } } } }
                }
            }]),
        )?,
        rule(
            relation("k.d/c", kind),
            json!([
                { "assert": relation(own, kind), "where": bound },
                { "assert": relation("q/d", "text:"),
                  "where": { "this": var("this"), "v": { "?": {} } } }
            ]),
        )?,
    ])
}

/// `q/d` from `x/s`, which puts the waiting rule in force.
fn releasing() -> Result<DeductiveRule> {
    rule(
        relation("q/d", "text:"),
        json!([{ "assert": relation("x/s", "text:"),
                 "where": { "this": var("this"), "v": var("v") } }]),
    )
}

fn facts(changes: &mut Changes) -> Result<()> {
    for (the, is) in [
        ("x/n", Value::SignedInt(1)),
        ("x/m", Value::SignedInt(2)),
        ("x/s", Value::String("s".into())),
    ] {
        changes.associate(
            the.parse()?,
            "id:alice".parse()?,
            is,
            dialog_corpus::Cardinality::Many,
        );
    }
    Ok(())
}

fn query(concept: Json, terms: Json, names: &[&str]) -> Result<PremiseQuery> {
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(
        json!({ "assert": concept, "where": terms }),
    )?);
    Ok(PremiseQuery::new(vec![premise], names.iter().copied())?)
}

fn entries() -> Result<PremiseQuery> {
    query(
        collection("integer:"),
        json!({ "this": var("e"), "v": { "the": var("k"), "is": var("v") } }),
        &["e", "k", "v"],
    )
}

fn relation_of(the: &str, kind: &str) -> Result<PremiseQuery> {
    query(
        relation(the, kind),
        json!({ "this": var("e"), "v": var("v") }),
        &["e", "v"],
    )
}

fn listed(rows: &[PremiseRow]) -> Vec<(Option<Value>, Option<Value>)> {
    let mut listed: Vec<_> = rows
        .iter()
        .map(|row| (row.get("k").cloned(), row.get("v").cloned()))
        .collect();
    listed.sort_by_key(|row| format!("{row:?}"));
    listed
}

async fn set_aside<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<usize> {
    Ok(rules_set_aside(branch, session).await?.len())
}

async fn rules_set_aside<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<(Option<Value>, Option<Value>)>> {
    let read = query(
        json!({ "with": { "v": {
            "the": "dialog.rule/quarantined", "as": "entity:", "cardinality": "many"
        } } }),
        json!({ "this": var("e"), "v": var("v") }),
        &["e", "v"],
    )?;
    let rows: Vec<PremiseRow> = branch
        .query()
        .select(read)
        .perform(session)
        .try_vec()
        .await?;
    let row = |row: &PremiseRow| (row.get("e").cloned(), row.get("v").cloned());
    Ok(rows.iter().map(row).collect())
}

/// The row of `dialog.rule/quarantined` for `rule`: one, under the name the
/// rule is written with, though it is met under both.
fn reported(rule: &DeductiveRule) -> (Option<Value>, Option<Value>) {
    let (_, written) = rule.conclusion().with().iter().next().expect("a field");
    let concept = ProgramAnalysis::node(&ConceptDescriptor::of_attribute(written));
    (
        Some(Value::Entity(rule.this())),
        Some(Value::Entity(concept)),
    )
}

/// The entry, `x/v` and what the waiting rule concludes, each read under
/// its own type, asked anew and live, and nothing set aside.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    in_force: bool,
) -> Result<()> {
    let values = if in_force { 1..=2 } else { 1..=1 };
    let held = |key: Option<Value>| -> Vec<_> {
        let values = values.clone().map(Value::SignedInt);
        values.map(|value| (key.clone(), Some(value))).collect()
    };
    assert_eq!(set_aside(branch, session).await?, 0, "before");
    for (read, expected) in [
        (entries()?, held(Some(Value::String("c".into())))),
        (relation_of("x/v", "integer:")?, held(None)),
        (relation_of("k.d/c", "integer:")?, held(None)),
    ] {
        let rows: Vec<PremiseRow> = branch
            .query()
            .select(read.clone())
            .perform(session)
            .try_vec()
            .await?;
        assert_eq!(listed(&rows), expected, "asked anew");
        let mut live = branch.subscribe(read);
        live.poll(session).await?;
        assert_eq!(listed(live.results()), expected, "live");
    }
    assert_eq!(set_aside(branch, session).await?, 0, "after");
    Ok(())
}

/// Every order of four.
fn orders() -> Vec<[usize; 4]> {
    let mut orders = Vec::new();
    for a in 0..4 {
        for b in (0..4).filter(|b| *b != a) {
            for c in (0..4).filter(|c| ![a, b].contains(c)) {
                orders.push([a, b, c, 6 - a - b - c]);
            }
        }
    }
    orders
}

async fn committed<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rules = rules("integer:", "x/m")?;
    for order in orders() {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let mut held = Changes::new();
        facts(&mut held)?;
        branch
            .transaction()
            .assert(held)
            .commit()
            .publish()
            .perform(session)
            .await?;
        for at in order {
            branch
                .transaction()
                .assert(&rules[at])
                .commit()
                .publish()
                .perform(session)
                .await?;
        }
        answers(&branch, session, false)
            .await
            .with_context(|| format!("{order:?}, waiting"))?;
        branch
            .transaction()
            .assert(&releasing()?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        answers(&branch, session, true)
            .await
            .with_context(|| format!("{order:?}, in force"))?;
    }
    Ok(())
}

/// The program of the issue, whose waiting rule concludes the entry as a
/// text: refused in every order at the last rule of the cycle, which types
/// it twice, and nothing is written.
async fn typed_twice<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rules = rules("text:", "x/s")?;
    for order in orders() {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let mut held = Changes::new();
        facts(&mut held)?;
        arrive(&branch, session, held).await?;
        // The first rule is on no cycle, so the last of the others closes it.
        let closing = order.iter().rposition(|at| *at != 0).expect("others");
        for (position, at) in order.into_iter().enumerate() {
            let before = branch.revision();
            let transaction = branch.transaction().assert(&rules[at]);
            let committed = transaction.commit().publish().perform(session).await;
            if position != closing {
                committed.with_context(|| format!("{order:?}, {position}"))?;
                continue;
            }
            let Err(CommitError::InvalidRule { rule, reason }) = &committed else {
                panic!("{order:?}: {committed:?}");
            };
            assert_eq!(*rule, rules[at].this(), "{order:?}");
            assert!(
                matches!(
                    reason,
                    RuleError::TypedRecursion {
                        collection: Some(_),
                        ..
                    }
                ),
                "{order:?}: {reason:?}"
            );
            let both = "on:k.d/c, which is also the entry \"c\" of k.d,";
            assert!(reason.to_string().contains(both), "{order:?}: {reason}");
            assert_eq!(branch.revision(), before, "{order:?}: nothing is written");
        }
        assert_eq!(set_aside(&branch, session).await?, 0, "{order:?}");
        answers_without(&branch, session, order[closing])
            .await
            .with_context(|| format!("{order:?}, refused"))?;
    }
    Ok(())
}

/// `x/v` and the entry of the program of [`typed_twice`] without the rule at
/// `gone`, one of the cycle's: the integer, but for an entry whose own
/// rule is gone. Asked anew and live.
async fn answers_without<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    gone: usize,
) -> Result<()> {
    let one = Some(Value::SignedInt(1));
    let entry = (Some(Value::String("c".into())), one.clone());
    let entry = if gone == 1 { vec![] } else { vec![entry] };
    for (read, expected) in [
        (entries()?, entry),
        (relation_of("x/v", "integer:")?, vec![(None, one)]),
    ] {
        let query = branch.query();
        let rows = query.select(read.clone()).perform(session).try_vec();
        let rows = listed(&rows.await?);
        ensure!(rows == expected, "anew: {rows:?}, not {expected:?}");
        let mut live = branch.subscribe(read);
        live.poll(session).await?;
        let rows = listed(live.results());
        ensure!(rows == expected, "live: {rows:?}, not {expected:?}");
    }
    Ok(())
}

/// The same rules a peer wrote, each in a revision of its own, in every
/// order: the last written of the cycle, and no other, is set aside, and is
/// reported before any read. A replica that pulls after each and one that
/// pulls all at once agree.
async fn typed_twice_pulled<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rules = rules("text:", "x/s")?;
    for order in orders() {
        let repo = test_repo(session, peer).await;
        let [theirs, each, whole] =
            ["theirs", "each", "whole"].map(|name| repo.branch(name).open());
        let theirs = theirs.perform(session).await?;
        let each = each.perform(session).await?;
        let whole = whole.perform(session).await?;
        let mut held = Changes::new();
        facts(&mut held)?;
        arrive(&theirs, session, held).await?;
        for at in order {
            let mut changes = Changes::new();
            rules[at].clone().assert(&mut changes);
            arrive(&theirs, session, changes).await?;
            let pull = each.pull(Download::MinimalRanges).from(&theirs);
            pull.perform(session).await?;
        }
        let pull = whole.pull(Download::MinimalRanges).from(&theirs);
        pull.perform(session).await?;
        let last = order.into_iter().rfind(|at| *at != 0).expect("others");
        for replica in [&each, &whole] {
            assert_eq!(
                rules_set_aside(replica, session).await?,
                vec![reported(&rules[last])],
                "{order:?}"
            );
            answers_without(replica, session, last)
                .await
                .with_context(|| format!("{order:?}, pulled"))?;
        }
    }
    Ok(())
}

/// The same rules as 0.5.0 stored them, which answers them all: the upgrade
/// moves every one, and one of the cycle is set aside and reported before any
/// read, with what to do: the same one in whatever order the four were
/// written. Every fact stays, and the other rules answer.
async fn typed_twice_upgraded<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let mut gone = Vec::new();
    for order in orders() {
        let without = upgraded(session, peer, order).await;
        gone.push(without.with_context(|| format!("{order:?}, upgraded"))?);
    }
    assert!(gone.iter().all(|at| *at == gone[0]), "{gone:?}");
    Ok(())
}

/// [`typed_twice_upgraded`] of the rules written in one order: the position
/// of the one set aside.
async fn upgraded<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    order: [usize; 4],
) -> Result<usize> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut held = Changes::new();
    facts(&mut held)?;
    arrive(&branch, session, held).await?;
    for at in order {
        let [this, conclusion, derives, reads, body] = STORED_BY_0_5[at];
        let mut changes = Changes::new();
        for (the, is) in [
            ("conclusion", Value::Entity(conclusion.parse()?)),
            ("derives", Value::Entity(derives.parse()?)),
            ("reads", Value::Entity(reads.parse()?)),
            ("source", Value::Bytes(unhex(body)?)),
        ] {
            let the = format!("dialog.rule/{the}").parse()?;
            changes.associate(the, this.parse()?, is, dialog_corpus::Cardinality::Many);
        }
        arrive(&branch, session, changes).await?;
    }
    branch.refresh(session).await?;

    let upgraded = branch.upgrade_rules().perform(session).await?;
    branch.refresh(session).await?;
    assert_eq!(upgraded.reinstalled.len(), 4, "{upgraded:?}");
    let aside = rules_set_aside(&branch, session).await?;
    let [(Some(Value::Entity(aside)), _)] = aside.as_slice() else {
        anyhow::bail!("one rule: {aside:?}");
    };
    let moved = upgraded.reinstalled.iter().find(|(_, now)| now == aside);
    let (before, _) = moved.context("a rule the upgrade moved")?;
    let gone = STORED_BY_0_5
        .iter()
        .position(|[this, ..]| *this == before.as_str())
        .context("one of the four")?;
    assert_ne!(gone, 0, "the first is on no cycle");

    let errors = query(
        relation("dialog.rule/error", "text:"),
        json!({ "this": var("e"), "v": var("v") }),
        &["e", "v"],
    )?;
    let source = branch.query();
    let errors = source.select(errors).perform(session).try_vec().await?;
    let [error] = errors.as_slice() else {
        anyhow::bail!("one error: {errors:?}");
    };
    assert_eq!(error.get("e"), Some(&Value::Entity(aside.clone())));
    let Some(Value::String(reason)) = error.get("v") else {
        anyhow::bail!("a text: {error:?}");
    };
    for said in [
        "on:k.d/c, which is also the entry \"c\" of k.d,",
        "conclude the values of the other type under a name of their own",
    ] {
        assert!(reason.contains(said), "{reason}");
    }

    answers_without(&branch, session, gone).await?;
    for (the, kind, value) in [
        ("x/n", "integer:", Value::SignedInt(1)),
        ("x/m", "integer:", Value::SignedInt(2)),
        ("x/s", "text:", Value::String("s".into())),
    ] {
        let source = branch.query();
        let rows = source.select(relation_of(the, kind)?).perform(session);
        assert_eq!(
            listed(&rows.try_vec().await?),
            [(None, Some(value))],
            "{the}"
        );
    }
    Ok(gone)
}

fn unhex(hex: &str) -> Result<Vec<u8>> {
    (0..hex.len())
        .step_by(2)
        .map(|at| Ok(u8::from_str_radix(&hex[at..at + 2], 16)?))
        .collect()
}

async fn arrived<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for in_force in [false, true] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let mut changes = Changes::new();
        facts(&mut changes)?;
        for rule in &rules("integer:", "x/m")? {
            rule.assert(&mut changes);
        }
        if in_force {
            releasing()?.assert(&mut changes);
        }
        arrive(&branch, session, changes).await?;
        branch.refresh(session).await?;
        answers(&branch, session, in_force).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_an_entry_whose_key_a_waiting_rule_concludes_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    committed(&session, &peer).await?;
    arrived(&session, &peer).await
}

#[dialog_common::test]
async fn it_leaves_out_a_waiting_rule_that_types_an_entry_again_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    typed_twice(&session, &peer).await?;
    typed_twice_pulled(&session, &peer).await?;
    typed_twice_upgraded(&session, &peer).await
}

/// Native only: the web has no filesystem.
/// `it_leaves_out_a_waiting_rule_that_types_an_entry_again_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_out_a_waiting_rule_that_types_an_entry_again_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    typed_twice(&session, &peer).await?;
    typed_twice_pulled(&session, &peer).await?;
    typed_twice_upgraded(&session, &peer).await
}

/// Native only: the web has no filesystem.
/// `it_reads_an_entry_whose_key_a_waiting_rule_concludes_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_an_entry_whose_key_a_waiting_rule_concludes_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    committed(&session, &peer).await?;
    arrived(&session, &peer).await
}
