//! A rule whose premise reads an attribute directly wakes on that
//! attribute.
//!
//! A premise may read a concept's fields or one relation's claims
//! directly (an attribute read). A commit wakes an inductive rule by the
//! relations its premises read, written down as the rule's
//! `dialog.rule/on` entries when it is installed, and wakes the rules
//! reading a deductive rule's conclusion by the relations that rule's
//! premises read, its `dialog.rule/reads` entries. A direct read with a
//! constant relation is one of them, under `when` and `unless` alike: a
//! write to it wakes an inductive rule reading it, and one reading the
//! conclusion of a deductive rule that reads it. A retraction of a
//! relation an `unless` premise reads does too.
//!
//! A direct read through a relation that is a variable names no relation
//! a write could be matched against, and an inductive rule holding one is
//! refused as it compiles, and as a body written as a plain fact.
//!
//! Each case installs its rules in a commit of their own, then writes the
//! facts its premises read in later commits, so what the rule concludes
//! is concluded only if the later commit wakes it. Run on the volatile
//! and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, CommitError, RuleError};
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::error::TypeError;
use dialog_query::rule::body::TERMS_FORMAT;
use dialog_query::types::Any;
use dialog_query::{
    AttributeDescriptor, AttributeQuery, ConceptDescriptor, DeductiveRule, InductiveRule, Negation,
    Premise, Proposition, Statement, Term, the,
};
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn thing() -> Entity {
    "thing:1".parse().expect("a test entity parses")
}

/// A concept of one field `out` under `the`, of cardinality many.
fn concept(the: &str) -> ConceptDescriptor {
    ConceptDescriptor::try_from(vec![(
        "out",
        AttributeDescriptor::new(
            the.parse::<Relation>().expect("a test relation parses"),
            "",
            dialog_query::Cardinality::Many,
            None,
        ),
    )])
    .expect("a concept")
}

/// `watch/marker` of `?this` is `?marker`, a concept premise.
fn marker() -> Premise {
    let proposition: Proposition = serde_json::from_value(json!({
        "assert": { "with": { "marker": { "the": "watch/marker", "as": "text:" } } },
        "where": { "this": var("this"), "marker": var("marker") }
    }))
    .expect("a concept premise");
    Premise::Assert(proposition)
}

/// `the` of `?this` is `is`, read directly.
fn read(the: Term<Relation>, is: Term<Any>) -> AttributeQuery {
    AttributeQuery::new(
        the,
        Term::<Entity>::var("this"),
        is,
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    )
}

/// `thing/color` of `?this` is `?out`, read directly.
fn color() -> Premise {
    read(Term::from(the!("thing/color")), Term::var("out")).into()
}

/// `unless` `thing/blocked` of `?this`, read directly.
fn unblocked() -> Premise {
    Premise::Unless(Negation(Proposition::Attribute(Box::new(read(
        Term::from(the!("thing/blocked")),
        Term::blank(),
    )))))
}

/// `marker` as `?out`: the marker premise binding the value it concludes.
fn marked() -> Premise {
    let proposition: Proposition = serde_json::from_value(json!({
        "assert": { "with": { "marker": { "the": "watch/marker", "as": "text:" } } },
        "where": { "this": var("this"), "marker": var("out") }
    }))
    .expect("a concept premise");
    Premise::Assert(proposition)
}

/// `assert! probe/out { this, out } when derived/seen { this, out }`.
fn watcher() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "out": { "the": "probe/out", "cardinality": "many" } } },
        "when": [{
            "assert": { "with": { "out": { "the": "derived/seen", "cardinality": "many" } } },
            "where": { "this": var("this"), "out": var("out") }
        }]
    }))?)
}

/// Commits `statement` alone.
async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    statement: impl Statement,
) -> Result<()> {
    branch
        .transaction()
        .assert(statement)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Commits the retraction of `statement` alone.
async fn retract<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    statement: impl Statement,
) -> Result<()> {
    branch
        .transaction()
        .retract(statement)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Every claim of `probe/out` of the thing the branch holds.
async fn out<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<Value>> {
    let selector = Selector::new().the("probe/out".parse()?).of(thing());
    let stream = branch.claims().select(selector).perform(session).await?;
    let facts: Vec<_> = stream.collect().await;
    facts
        .into_iter()
        .map(|item| Ok(item.and_then(|view| view.to_owned())?.is))
        .collect()
}

async fn open<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<Branch> {
    let repo = test_repo(session, peer).await;
    Ok(repo.branch("main").open().perform(session).await?)
}

/// An inductive rule reading `thing/color` directly fires on a later
/// commit asserting `thing/color` alone.
async fn inductive_fires_on_the_attribute_it_reads<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = open(session, peer).await?;
    let rule = InductiveRule::new(concept("probe/out"), vec![marker(), color()])?;
    commit(&branch, session, rule).await?;
    commit(
        &branch,
        session,
        the!("watch/marker").of(thing()).is("x".to_string()),
    )
    .await?;
    assert_eq!(out(&branch, session).await?, vec![], "no color yet");

    commit(
        &branch,
        session,
        the!("thing/color").of(thing()).is("red".to_string()),
    )
    .await?;
    assert_eq!(
        out(&branch, session).await?,
        vec![Value::String("red".into())],
        "asserting the attribute the rule reads directly fires it"
    );
    Ok(())
}

/// An inductive rule whose `unless` premise reads `thing/blocked`
/// directly fires on a later commit retracting `thing/blocked` alone.
async fn inductive_fires_on_the_retraction_it_waits_for<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = open(session, peer).await?;
    let rule = InductiveRule::new(concept("probe/out"), vec![marked(), unblocked()])?;
    commit(&branch, session, rule).await?;
    let mut both = Changes::new();
    both.associate(
        "thing/blocked".parse()?,
        thing(),
        Value::Boolean(true),
        Cardinality::Many,
    );
    both.associate(
        "watch/marker".parse()?,
        thing(),
        Value::String("x".into()),
        Cardinality::Many,
    );
    commit(&branch, session, both).await?;
    assert_eq!(out(&branch, session).await?, vec![], "the thing is blocked");

    retract(&branch, session, the!("thing/blocked").of(thing()).is(true)).await?;
    assert_eq!(
        out(&branch, session).await?,
        vec![Value::String("x".into())],
        "retracting the attribute the rule's unless premise reads directly fires it"
    );
    Ok(())
}

/// An inductive rule reading the conclusion of a deductive rule that
/// reads `thing/color` directly fires on a later commit asserting
/// `thing/color` alone.
async fn deductive_reader_fires_on_the_attribute_read<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = open(session, peer).await?;
    let deduce = DeductiveRule::new(concept("derived/seen"), vec![marker(), color()])?;
    let mut rules = Changes::new();
    deduce.assert(&mut rules);
    watcher()?.assert(&mut rules);
    commit(&branch, session, rules).await?;
    commit(
        &branch,
        session,
        the!("watch/marker").of(thing()).is("x".to_string()),
    )
    .await?;
    assert_eq!(out(&branch, session).await?, vec![], "no color yet");

    commit(
        &branch,
        session,
        the!("thing/color").of(thing()).is("red".to_string()),
    )
    .await?;
    assert_eq!(
        out(&branch, session).await?,
        vec![Value::String("red".into())],
        "asserting the attribute a deductive rule reads directly fires its reader"
    );
    Ok(())
}

/// An inductive rule reading the conclusion of a deductive rule whose
/// `unless` premise reads `thing/blocked` directly fires on a later
/// commit retracting `thing/blocked` alone.
async fn deductive_reader_fires_on_the_retraction_waited_for<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = open(session, peer).await?;
    let deduce = DeductiveRule::new(concept("derived/seen"), vec![marked(), unblocked()])?;
    let mut rules = Changes::new();
    deduce.assert(&mut rules);
    watcher()?.assert(&mut rules);
    commit(&branch, session, rules).await?;
    let mut both = Changes::new();
    both.associate(
        "thing/blocked".parse()?,
        thing(),
        Value::Boolean(true),
        Cardinality::Many,
    );
    both.associate(
        "watch/marker".parse()?,
        thing(),
        Value::String("x".into()),
        Cardinality::Many,
    );
    commit(&branch, session, both).await?;
    assert_eq!(out(&branch, session).await?, vec![], "the thing is blocked");

    retract(&branch, session, the!("thing/blocked").of(thing()).is(true)).await?;
    assert_eq!(
        out(&branch, session).await?,
        vec![Value::String("x".into())],
        "retracting the attribute a deductive rule's unless premise reads directly fires its reader"
    );
    Ok(())
}

/// A rule an earlier release installed has no trigger entry for the
/// relation it reads directly: its entries are written as it is
/// installed, and nothing writes them again. It does not wake on that
/// relation until it is asserted again, which writes the entry and
/// evaluates it in full; from then on it wakes on it.
#[dialog_common::test]
async fn it_files_a_rule_stored_without_its_entry_when_asserted_again() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let branch = open(&session, &peer).await?;
    let rule = InductiveRule::new(concept("probe/out"), vec![marker(), color()])?;
    // As that release's engine wrote it (R39).
    let mut earlier = Changes::new();
    earlier.record(
        "dialog.rule/source".parse()?,
        rule.this(),
        Value::Bytes(rule.encode()),
        Cardinality::Many,
    );
    earlier.record(
        "dialog.rule/induces".parse()?,
        rule.this(),
        Value::Entity(rule.conclusion().this()),
        Cardinality::Many,
    );
    earlier.record(
        "dialog.rule/on".parse()?,
        rule.this(),
        Value::Entity("on:watch/marker".parse()?),
        Cardinality::Many,
    );
    commit(&branch, &session, earlier).await?;
    commit(
        &branch,
        &session,
        the!("watch/marker").of(thing()).is("x".to_string()),
    )
    .await?;
    commit(
        &branch,
        &session,
        the!("thing/color").of(thing()).is("red".to_string()),
    )
    .await?;
    assert_eq!(
        out(&branch, &session).await?,
        vec![],
        "a rule stored without the entry does not wake on the relation"
    );

    commit(&branch, &session, rule).await?;
    assert_eq!(
        out(&branch, &session).await?,
        vec![Value::String("red".into())],
        "asserted again, the rule is evaluated in full"
    );
    commit(
        &branch,
        &session,
        the!("thing/color").of(thing()).is("blue".to_string()),
    )
    .await?;
    let mut values = out(&branch, &session).await?;
    values.sort_by_key(|value| format!("{value:?}"));
    assert_eq!(
        values,
        vec![Value::String("blue".into()), Value::String("red".into())],
        "asserted again, the rule wakes on the relation"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_fires_an_inductive_rule_on_an_attribute_it_reads_directly_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    inductive_fires_on_the_attribute_it_reads(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_an_inductive_rule_on_a_retraction_its_unless_reads_directly_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    inductive_fires_on_the_retraction_it_waits_for(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_the_reader_of_a_deductive_rule_reading_an_attribute_directly_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    deductive_reader_fires_on_the_attribute_read(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_the_reader_of_a_deductive_rule_on_a_retraction_its_unless_reads_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    deductive_reader_fires_on_the_retraction_waited_for(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_fires_an_inductive_rule_on_an_attribute_it_reads_directly_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_an_inductive_rule_on_an_attribute_it_reads_directly_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    inductive_fires_on_the_attribute_it_reads(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_fires_the_reader_of_a_deductive_rule_reading_an_attribute_directly_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_the_reader_of_a_deductive_rule_reading_an_attribute_directly_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    deductive_reader_fires_on_the_attribute_read(&session, &peer).await
}

/// An inductive rule reading an attribute directly through a variable
/// relation, or through a constant that is no relation, is refused as
/// it compiles, naming the premise.
#[dialog_common::test]
fn it_refuses_an_inductive_rule_reading_a_relation_that_is_not_a_constant() -> Result<()> {
    let variable = InductiveRule::new(
        concept("probe/out"),
        vec![marker(), read(Term::var("a"), Term::var("out")).into()],
    );
    assert!(
        matches!(&variable, Err(TypeError::UnnamedRelation { premise }) if premise.contains("?a")),
        "{variable:?}"
    );

    let text = serde_json::from_value::<InductiveRule>(json!({
        "assert!": { "with": { "out": { "the": "probe/out", "cardinality": "many" } } },
        "when": [
            {
                "assert": { "with": { "marker": { "the": "watch/marker", "as": "text:" } } },
                "where": { "this": var("this"), "marker": var("marker") }
            },
            {
                "assert": { "the": "thing/color", "cardinality": "many" },
                "where": { "of": var("this"), "is": var("out") }
            }
        ]
    }));
    let refused = text.as_ref().map_err(ToString::to_string);
    assert!(
        matches!(&refused, Err(message) if message.contains("thing/color") && message.contains("must be a constant")),
        "{refused:?}"
    );
    Ok(())
}

/// A body holding such a rule, written as a plain fact, is refused at
/// commit as a rule that does not compile, and nothing of the commit is
/// written: no rule body, no trigger entry, not the fact beside it.
#[dialog_common::test]
async fn it_refuses_a_stored_inductive_rule_reading_a_variable_relation() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let branch = open(&session, &peer).await?;
    let before = branch.revision();
    let body = serde_ipld_dagcbor::to_vec(&json!({
        "format": TERMS_FORMAT,
        "rule": {
            "assert!": { "with": { "out": { "the": "probe/out", "cardinality": "many" } } },
            "when": [
                {
                    "assert": { "with": { "marker": { "the": "watch/marker", "as": "text:" } } },
                    "where": { "this": var("this"), "marker": var("marker") }
                },
                {
                    "assert": { "the": var("a"), "cardinality": "many" },
                    "where": { "of": var("this"), "is": var("out") }
                }
            ]
        }
    }))?;
    let rule: Entity = "rule:variable-relation".parse()?;
    let mut changes = Changes::new();
    changes.associate(
        "dialog.rule/source".parse()?,
        rule.clone(),
        Value::Bytes(body),
        Cardinality::Many,
    );
    changes.associate(
        "dialog.rule/on".parse()?,
        rule.clone(),
        Value::Entity("on:watch/marker".parse()?),
        Cardinality::Many,
    );
    changes.associate(
        "watch/marker".parse()?,
        thing(),
        Value::String("x".into()),
        Cardinality::Many,
    );
    let refused = branch
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(&session)
        .await
        .map(|_| ());
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule {
                rule: refused,
                reason: RuleError::IllTyped { reason },
            }) if *refused == rule && reason.contains("?a") && reason.contains("must be a constant")
        ),
        "{refused:?}"
    );
    assert_eq!(branch.revision(), before, "no revision is published");
    branch.refresh(&session).await?;
    for selector in [
        Selector::new().the("dialog.rule/source".parse()?),
        Selector::new().the("dialog.rule/on".parse()?),
        Selector::new().of(thing()),
    ] {
        let rows: Vec<_> = branch
            .claims()
            .select(selector)
            .perform(&session)
            .await?
            .collect()
            .await;
        assert!(rows.is_empty(), "nothing is written");
    }
    Ok(())
}
