//! A second body stored under a rule's entity changes nothing about the
//! rule.
//!
//! A rule's entity is the hash of its body. A peer may write another
//! `dialog.rule/source` there: bytes that are no rule, another rule's
//! body, or a body in a format only a later release reads. Each case
//! stores one beside a rule in force, one that is read before the rule's
//! own body and one that is read after it, and asks what the rule does
//! everywhere it is read: in a select, in a live query, in the effect
//! that is the rule, in an effect that reads what the rule derives, and
//! in a branch loaded afresh. Run on the volatile and the filesystem
//! providers.

mod lines;
mod many;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::proposition::Proposition;
use dialog_query::query::Output as _;
use dialog_query::rule::body::FORMAT;
use dialog_query::{
    ConceptConclusion, ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule, Negation,
    Parameters, Premise, Statement as _, Term, the,
};
use futures_util::TryStreamExt as _;
use std::collections::BTreeMap;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::{source_attr, source_selector};
use crate::{Branch, Repository};

/// A concept of one text field `name` under `the`.
fn named(the: &str) -> ConceptDescriptor {
    serde_json::from_value(serde_json::json!({
        "with": { "name": { "the": the, "as": "text:" } }
    }))
    .expect("a concept")
}

/// The query of `named(the)`.
fn asking(the: &str) -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    ConceptQuery {
        predicate: named(the),
        terms,
    }
}

/// The deductive rule concluding `to` from `from`.
fn deducing(to: &str, from: &str) -> Result<DeductiveRule> {
    Ok(DeductiveRule::new(
        named(to),
        vec![Premise::Assert(Proposition::Concept(asking(from)))],
    )?)
}

/// The inductive rule asserting `to` from `from` where it is not there.
fn inducing(to: &str, from: &str) -> Result<InductiveRule> {
    Ok(InductiveRule::new(
        named(to),
        vec![
            Premise::Assert(Proposition::Concept(asking(from))),
            Premise::Unless(Negation(Proposition::Concept(asking(to)))),
        ],
    )?)
}

/// What stands beside the rule's own body.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Other {
    /// Bytes that are no rule.
    Garbage,
    /// The body of another rule that is well formed.
    Rule,
    /// A body in the format after the one this release writes, which a
    /// later release may store beside this one's, under the same entity.
    Newer,
}

/// Which body a read of the entity finds first.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Place {
    /// The other one.
    Before,
    /// The rule's own.
    After,
}

/// The `n`th body of the kind `other` that is not the rule's. Bodies are
/// read in the order of their bytes, so these begin apart.
fn another(other: Other, n: u8) -> Result<Vec<u8>> {
    Ok(match other {
        Other::Garbage => [&[n * 8 + 7][..], b"no rule"].concat(),
        Other::Rule => {
            let domain = char::from(b'a' + n % 26);
            let (to, from) = (format!("{domain}{n}/name"), format!("{domain}{n}.of/name"));
            // A rule that writes sorts after one that deduces.
            match n % 2 {
                0 => deducing(&to, &from)?.encode(),
                _ => inducing(&to, &from)?.encode(),
            }
        }
        // A map of more keys sorts after one of fewer.
        Other::Newer => {
            let mut body = BTreeMap::from([("format".to_string(), FORMAT + 1)]);
            body.extend((0..n % 8).map(|at| (format!("later{at}"), u64::from(n))));
            serde_ipld_dagcbor::to_vec(&body)?
        }
    })
}

/// The bodies the branch stores under `rule`, in the order they are read.
async fn bodies<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<Vec<u8>>> {
    let facts: Vec<_> = branch
        .claims()
        .select(source_selector(rule))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts
        .into_iter()
        .filter_map(|fact| match fact.is {
            Value::Bytes(bytes) => Some(bytes),
            _ => None,
        })
        .collect())
}

/// `body` stored under `rule`, as a peer's arrives.
async fn arrives<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
    body: Vec<u8>,
) -> Result<()> {
    let mut changes = Changes::new();
    changes.associate(
        source_attr(),
        rule.clone(),
        Value::Bytes(body),
        Cardinality::Many,
    );
    arrive(branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// A body of the kind `other` that a read of `rule` finds at `place`,
/// told on a scratch branch that holds the rule's own body `own`.
async fn placed<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &Entity,
    own: &[u8],
    (other, place): (Other, Place),
) -> Result<Vec<u8>> {
    let scratch = repo.branch("scratch").open().perform(session).await?;
    arrives(&scratch, session, rule, own.to_vec()).await?;
    for n in 0..32 {
        let body = another(other, n)?;
        arrives(&scratch, session, rule, body.clone()).await?;
        let held = bodies(&scratch, session, rule).await?;
        let at = |body: &[u8]| held.iter().position(|held| held == body);
        let found = match at(&body) < at(own) {
            true => Place::Before,
            false => Place::After,
        };
        if found == place {
            return Ok(body);
        }
    }
    anyhow::bail!("no body of 32 is read {place:?} the rule's own")
}

/// The names a query's rows hold, sorted.
fn names(rows: &[ConceptConclusion]) -> Vec<String> {
    let mut names: Vec<String> = rows
        .iter()
        .filter_map(|row| match row.source().value_of("name") {
            Some(Value::String(name)) => Some(name.clone()),
            _ => None,
        })
        .collect();
    names.sort();
    names
}

/// The names the branch holds or derives under `the`.
async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<String>> {
    let rows = branch
        .query()
        .select(asking(the))
        .perform(session)
        .try_vec()
        .await?;
    Ok(names(&rows))
}

/// The rows of `dialog.rule/error` of `rule`, sorted.
pub(super) async fn errors<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<String>> {
    let mut every_error = asking("dialog.rule/error");
    every_error.predicate = serde_json::from_value(serde_json::json!({
        "with": { "name": {
            "the": "dialog.rule/error", "as": "text:", "cardinality": "many"
        } }
    }))?;
    let rows = branch
        .query()
        .select(every_error)
        .perform(session)
        .try_vec()
        .await?;
    let rows: Vec<_> = rows
        .into_iter()
        .filter(|row| row.entity() == rule)
        .collect();
    Ok(names(&rows))
}

/// Commits `person/name` of a new entity.
async fn person<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    name: &str,
) -> Result<()> {
    branch
        .transaction()
        .assert(the!("person/name").of(Entity::new()?).is(name.to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// Every kind of body, at each place.
const CASES: [(Other, Place); 6] = [
    (Other::Garbage, Place::Before),
    (Other::Garbage, Place::After),
    (Other::Rule, Place::Before),
    (Other::Rule, Place::After),
    (Other::Newer, Place::Before),
    (Other::Newer, Place::After),
];

/// What did not stay as it was, by case and by what was asked.
type Changed = Vec<String>;

/// Notes in `changed` where `found` is not `expected`.
fn check(changed: &mut Changed, asked: &str, found: Vec<String>, expected: &[&str]) {
    if found != expected {
        changed.push(format!("{asked}: {found:?}, expected {expected:?}"));
    }
}

/// A rule in force, an effect, and an effect that reads what the rule
/// derives go on as before once another body stands under the entity of
/// each of the first two.
async fn beside_a_rule_in_force<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let display = deducing("person.display/name", "person/name")?;
    let copy = inducing("person.copy/name", "person/name")?;
    let follow = inducing("person.follow/name", "person.display/name")?;
    let mut changed = Changed::new();
    for case in CASES {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        branch
            .transaction()
            .assert(&display)
            .assert(&copy)
            .assert(&follow)
            .commit()
            .publish()
            .perform(session)
            .await?;
        person(&branch, session, "Alice").await?;
        let mut live = branch.subscribe(asking("person.display/name"));
        live.poll(session).await?;
        assert_eq!(names(live.results()), ["Alice"], "{case:?}: before");

        for (rule, own) in [
            (display.this(), display.encode()),
            (copy.this(), copy.encode()),
        ] {
            let body = placed(&repo, session, &rule, &own, case).await?;
            arrives(&branch, session, &rule, body).await?;
        }

        let mut check = |asked: &str, found, expected: &[&str]| {
            check(&mut changed, &format!("{case:?}, {asked}"), found, expected)
        };
        live.poll(session).await?;
        check("live, once it arrived", names(live.results()), &["Alice"]);
        let found = read(&branch, session, "person.display/name").await?;
        check("a select", found, &["Alice"]);

        person(&branch, session, "Bob").await?;
        live.poll(session).await?;
        let both: &[&str] = &["Alice", "Bob"];
        check("live, after a commit", names(live.results()), both);
        for (asked, the) in [
            ("a select after a commit", "person.display/name"),
            ("the effect", "person.copy/name"),
            (
                "the effect reading what the rule derives",
                "person.follow/name",
            ),
        ] {
            let found = read(&branch, session, the).await?;
            check(asked, found, both);
        }
        let fresh = repo.branch("main").load().perform(session).await?;
        let found = read(&fresh, session, "person.display/name").await?;
        check("a branch loaded afresh", found, both);
        for (kind, rule) in [("rule", display.this()), ("effect", copy.this())] {
            let told = errors(&fresh, session, &rule).await?;
            check(
                &format!("reports of the {kind}'s entity"),
                told.iter().map(|told| told[..6].to_string()).collect(),
                &["beside"],
            );
        }
    }
    assert!(changed.is_empty(), "{}", changed.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_rule_beside_another_body() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    beside_a_rule_in_force(&session, &peer).await
}

/// The rules installed on a branch that holds another body under each
/// one's entity already fire in the commit that installs them, and go on
/// firing in the one that withdraws the other body and in the ones after.
async fn over_another_body<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let display = deducing("person.display/name", "person/name")?;
    let copy = inducing("person.copy/name", "person/name")?;
    let follow = inducing("person.follow/name", "person.display/name")?;
    let mut changed = Changed::new();
    for case in CASES {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let mut others = Vec::new();
        for (rule, own) in [
            (display.this(), display.encode()),
            (copy.this(), copy.encode()),
        ] {
            let body = placed(&repo, session, &rule, &own, case).await?;
            arrives(&branch, session, &rule, body.clone()).await?;
            others.push((rule, body));
        }
        branch
            .transaction()
            .assert(&display)
            .assert(&copy)
            .assert(&follow)
            .assert(
                the!("person/name")
                    .of(Entity::new()?)
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(session)
            .await?;
        let mut firing = Vec::new();
        for the in ["person.copy/name", "person.follow/name"] {
            firing.push((the, "installed", read(&branch, session, the).await?));
        }

        let mut changes = Changes::new();
        for (rule, body) in others {
            changes.dissociate(source_attr(), rule, Value::Bytes(body));
        }
        the!("person/name")
            .of(Entity::new()?)
            .is("Bob".to_string())
            .assert(&mut changes);
        arrive(&branch, session, changes).await?;
        branch.refresh(session).await?;
        for (rule, own) in [
            (display.this(), display.encode()),
            (copy.this(), copy.encode()),
        ] {
            assert_eq!(bodies(&branch, session, &rule).await?, [own], "{case:?}");
        }
        person(&branch, session, "Carol").await?;
        for the in ["person.copy/name", "person.follow/name"] {
            firing.push((the, "withdrawn", read(&branch, session, the).await?));
        }
        for (the, when, found) in firing {
            let expected: &[&str] = match when {
                "installed" => &["Alice"],
                _ => &["Alice", "Bob", "Carol"],
            };
            check(
                &mut changed,
                &format!("{case:?}, {the}, {when}"),
                found,
                expected,
            );
        }
    }
    assert!(changed.is_empty(), "{}", changed.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_fires_a_rule_installed_over_another_body() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    over_another_body(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_a_rule_installed_over_another_body` pins the same scenario on
/// the browser's storage.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_rule_installed_over_another_body_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    over_another_body(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_keeps_a_rule_beside_another_body` pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_rule_beside_another_body_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    beside_a_rule_in_force(&session, &peer).await
}
