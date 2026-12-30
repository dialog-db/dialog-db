//! A rule that follows a ring, and is no part of it.
//!
//! Two rules turn the tag of a page round: "w" becomes "v", and "v" becomes
//! "w". A third copies the tag of a page to the page after it. It writes the
//! ring's own relation, on another entity, so by what the three write and read
//! they lead to one another, and it may be the one installed last. But the
//! first two turn without it, on whatever page has a tag, so it stays: one of
//! them is set aside, in whichever order the rules and the pages arrive, and
//! the second page gets the tag.
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, CommitError, Entry, Report};
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Update, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::{InductiveRule, Statement};
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

const TAG: &str = "xyz.g/tag";
const NEXT: &str = "xyz.g/next";

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn field(the: &str, kind: &str) -> Json {
    json!({ "with": { "it": { "the": the, "as": kind, "cardinality": "one" } } })
}

fn tag() -> Json {
    field(TAG, "text:")
}

/// What is tagged `from` is tagged `to`.
fn turns(from: &str, to: &str) -> Result<InductiveRule> {
    turns_in(TAG, from, to)
}

/// [`turns`], in another relation.
fn turns_in(the: &str, from: &str, to: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": field(the, "text:"),
        "when": [
            { "assert": field(the, "text:"), "where": { "this": var("this"), "it": from } },
            { "assert": "==", "where": { "this": var("it"), "is": to } }
        ]
    }))?)
}

/// What comes after a page has its tag.
fn follows() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": tag(),
        "when": [
            { "assert": tag(), "where": { "this": var("page"), "it": var("it") } },
            { "assert": field(NEXT, "entity:"), "where": { "this": var("page"), "it": var("this") } }
        ],
        "unless": [{ "assert": tag(), "where": { "this": var("this"), "it": var("it") } }]
    }))?)
}

/// One commit of a case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    /// `p:2` comes after `p:1`.
    Link,
    /// "w" becomes "v".
    One,
    /// "v" becomes "w".
    Two,
    /// `p:1` is tagged "w".
    Page,
    /// The rule that follows.
    Follow,
}

impl Step {
    fn rule(self) -> Result<Option<InductiveRule>> {
        Ok(match self {
            Step::One => Some(turns("w", "v")?),
            Step::Two => Some(turns("v", "w")?),
            Step::Follow => Some(follows()?),
            Step::Link | Step::Page => None,
        })
    }

    fn changes(self) -> Result<Changes> {
        let mut changes = Changes::new();
        let one = Cardinality::One;
        match self {
            Step::Link => {
                changes.associate(NEXT.parse()?, page(1), Value::Entity(page(2)), one);
            }
            Step::Page => {
                changes.associate(TAG.parse()?, page(1), Value::String("w".into()), one);
            }
            _ => {
                if let Some(rule) = self.rule()? {
                    rule.assert(&mut changes);
                }
            }
        }
        Ok(changes)
    }
}

fn page(number: u32) -> Entity {
    format!("p:{number}").parse().expect("a page")
}

/// Commit `step`, and answer the rules it set aside.
async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    step: Step,
) -> Result<BTreeSet<Entity>, CommitError> {
    publish(branch, session, step.changes().expect("a step")).await
}

/// [`commit`], of `changes`.
async fn publish<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    changes: Changes,
) -> Result<BTreeSet<Entity>, CommitError> {
    let report = Report::default();
    branch
        .transaction()
        .assert(changes)
        .reporting(&report)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let entries = report.entries().into_iter();
    Ok(entries
        .filter_map(|entry| match entry {
            Entry::Unsettled { rule, .. } => Some(rule),
            _ => None,
        })
        .collect())
}

/// The tags `page` holds.
async fn tags<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    page: Entity,
) -> Result<Vec<Value>> {
    values(branch, session, TAG, page).await
}

/// The values of `the` that `page` holds.
async fn values<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    page: Entity,
) -> Result<Vec<Value>> {
    let selector = Selector::new().the(the.parse()?).of(page);
    let stream = branch.claims().select(selector).perform(session).await?;
    let facts: Vec<_> = stream.collect().await;
    let values = facts.into_iter();
    values
        .map(|item| Ok(item.and_then(|view| view.to_owned())?.is))
        .collect()
}

/// Every order of the five commits, where the rule that follows is installed
/// after both of the ring, between them or before them. No commit fails but
/// one that installs the last rule of the ring over a page it turns on; the
/// only rule set aside is that one; and both pages end with one tag.
async fn a_follower_stays<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    use Step::{Follow, Link, One, Page, Two};
    let orders = [
        [Link, One, Two, Page, Follow],
        [One, Two, Page, Follow, Link],
        [Link, One, Two, Follow, Page],
        [Link, Follow, One, Two, Page],
        [Link, One, Follow, Two, Page],
        [One, Follow, Two, Page, Link],
        [Follow, Two, One, Link, Page],
        [Two, One, Page, Link, Follow],
    ];
    for order in orders {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let ring = order.iter().rfind(|step| matches!(step, One | Two));
        let last = ring.expect("a rule of the ring").rule()?;
        let last = last.expect("a rule").this();
        let mut aside = BTreeSet::new();
        for step in order {
            aside.extend(commit(&branch, session, step).await?);
            branch.refresh(session).await?;
        }
        assert_eq!(aside, BTreeSet::from([last]), "{order:?}");
        let first = tags(&branch, session, page(1)).await?;
        assert_eq!(first.len(), 1, "{order:?}: {first:?}");
        assert_eq!(tags(&branch, session, page(2)).await?, first, "{order:?}");
    }
    Ok(())
}

/// Two rings turn at once, in one relation on two pages, or in two relations
/// on one page: of each the rule installed last is set aside, however the four
/// are installed between one another, and each value comes to rest. So does the
/// ring beside a rule that copies its value into another relation, and the
/// copy follows.
async fn two_rings_lose_a_rule_each<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    const KIND: &str = "xyz.g/kind";
    let first = [turns("w", "v")?, turns("v", "w")?];
    for (the, one, two) in [(TAG, "x", "y"), (KIND, "w", "v")] {
        let second = [turns_in(the, one, two)?, turns_in(the, two, one)?];
        let [a, b] = &first;
        let [c, d] = &second;
        for order in [[a, b, c, d], [a, c, b, d], [c, a, b, d], [b, d, c, a]] {
            let case = format!("{the}: {:?}", order.map(|rule| rule.this()));
            let repo = test_repo(session, peer).await;
            let branch = repo.branch("main").open().perform(session).await?;
            for rule in order {
                let commit = branch.transaction().assert(rule.clone()).commit();
                commit.publish().perform(session).await?;
                branch.refresh(session).await?;
            }
            let last = |ring: &[InductiveRule; 2]| {
                let last = order.iter().rfind(|rule| ring.contains(**rule));
                last.expect("a rule of the ring").this()
            };
            let other = page(if the == TAG { 2 } else { 1 });
            let mut turning = Changes::new();
            for (the, page, is) in [(TAG, page(1), "w"), (the, other.clone(), one)] {
                let is = Value::String(is.into());
                turning.associate(the.parse()?, page, is, Cardinality::One);
            }
            let aside = publish(&branch, session, turning).await?;
            assert_eq!(
                aside,
                BTreeSet::from([last(&first), last(&second)]),
                "{case}"
            );
            branch.refresh(session).await?;
            for (the, page) in [(TAG, page(1)), (the, other)] {
                let held = values(&branch, session, the, page).await?;
                assert_eq!(held.len(), 1, "{case}: {held:?}");
            }
        }
    }

    let copies: InductiveRule = serde_json::from_value(json!({
        "assert!": field(KIND, "text:"),
        "when": [{ "assert": tag(), "where": { "this": var("this"), "it": var("it") } }]
    }))?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    for rule in [&first[0], &first[1], &copies] {
        let commit = branch.transaction().assert(rule.clone()).commit();
        commit.publish().perform(session).await?;
        branch.refresh(session).await?;
    }
    let aside = commit(&branch, session, Step::Page).await?;
    assert_eq!(aside, BTreeSet::from([first[1].this()]));
    branch.refresh(session).await?;
    let copied = values(&branch, session, KIND, page(1)).await?;
    assert_eq!(copied, [Value::String("v".into())]);
    assert_eq!(tags(&branch, session, page(1)).await?, copied);
    Ok(())
}

/// Four rules on two relations, whose rounds pass through every rule or turn
/// between two alone, by what the page starts from. The rules set aside are
/// the same from every start: replicas that hold them and write another value
/// each leave out the same ones.
async fn every_start_loses_the_same_rules<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    const KIND: &str = "xyz.g/kind";
    let both = || {
        json!({ "with": {
            "it": { "the": TAG, "as": "text:", "cardinality": "one" },
            "kind": { "the": KIND, "as": "text:", "cardinality": "one" }
        } })
    };
    let of = |concept: Json, it: &str| json!({ "assert": concept, "where": { "this": var("this"), "it": it } });
    let is = |name: &str, value: &str| json!({ "assert": "==", "where": { "this": var(name), "is": value } });
    let rule = |head: Json, when: Json| -> Result<InductiveRule> {
        Ok(serde_json::from_value(
            json!({ "assert!": head, "when": when }),
        )?)
    };
    let kind = || field(KIND, "text:");
    let a = turns("a", "b")?;
    let b = rule(
        tag(),
        json!([of(tag(), "b"), of(kind(), "y"), is("it", "a")]),
    )?;
    let c = rule(
        both(),
        json!([
            of(tag(), "b"),
            of(kind(), "x"),
            is("it", "a"),
            is("kind", "y")
        ]),
    )?;
    let d = rule(
        kind(),
        json!([of(tag(), "b"), of(kind(), "y"), is("it", "x")]),
    )?;
    // Without D, A and B turn on, and without B the other three do. Without
    // C nothing does.
    for order in [[&a, &b, &c, &d], [&a, &b, &d, &c]] {
        let aside = BTreeSet::from([c.this()]);
        for (tagged, kinded) in [("a", "x"), ("b", "x"), ("a", "y"), ("b", "y")] {
            let repo = test_repo(session, peer).await;
            let branch = repo.branch("main").open().perform(session).await?;
            for rule in order {
                let commit = branch.transaction().assert(rule.clone()).commit();
                commit.publish().perform(session).await?;
                branch.refresh(session).await?;
            }
            let mut start = Changes::new();
            for (the, is) in [(TAG, tagged), (KIND, kinded)] {
                let is = Value::String(is.into());
                start.associate(the.parse()?, page(1), is, Cardinality::One);
            }
            let set_aside = publish(&branch, session, start).await?;
            assert_eq!(set_aside, aside, "from {tagged}, {kinded}");
        }
    }
    Ok(())
}

/// The last rule of the ring is refused where it is installed over a page the
/// two turn on, beside the rule that follows them or not, and the commit
/// names the rule of the ring. Nothing of it is kept.
async fn a_ring_is_refused<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    use Step::{Follow, Link, One, Page, Two};
    for order in [
        &[Link, One, Page, Two][..],
        &[Link, One, Follow, Page, Two],
        &[Link, Follow, Page, One, Two],
    ] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let (last, before) = order.split_last().expect("a step");
        for step in before {
            commit(&branch, session, *step).await?;
            branch.refresh(session).await?;
        }
        let head = branch.revision();
        let held = tags(&branch, session, page(1)).await?;
        let rule = last.rule()?.expect("a rule").this();
        let refused = commit(&branch, session, *last).await;
        assert!(
            matches!(&refused, Err(CommitError::InductionDivergence(why))
                if why.rule.as_ref() == Some(&rule)),
            "{order:?}: {refused:?}"
        );
        branch.refresh(session).await?;
        assert_eq!(branch.revision(), head, "{order:?}");
        assert_eq!(tags(&branch, session, page(1)).await?, held, "{order:?}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_rule_that_follows_a_ring_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    a_follower_stays(&session, &peer).await
}

#[dialog_common::test]
async fn it_refuses_the_last_rule_of_a_ring_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    a_ring_is_refused(&session, &peer).await
}

#[dialog_common::test]
async fn it_sets_the_same_rules_aside_from_every_start_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    every_start_loses_the_same_rules(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// `it_sets_the_same_rules_aside_from_every_start_on_a_volatile_branch` covers it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_the_same_rules_aside_from_every_start_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    every_start_loses_the_same_rules(&session, &peer).await
}

#[dialog_common::test]
async fn it_breaks_two_rings_at_once_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    two_rings_lose_a_rule_each(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// `it_breaks_two_rings_at_once_on_a_volatile_branch` covers it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_breaks_two_rings_at_once_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    two_rings_lose_a_rule_each(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// `it_keeps_a_rule_that_follows_a_ring_on_a_volatile_branch` covers it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_rule_that_follows_a_ring_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    a_follower_stays(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// `it_refuses_the_last_rule_of_a_ring_on_a_volatile_branch` covers it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_the_last_rule_of_a_ring_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    a_ring_is_refused(&session, &peer).await
}
