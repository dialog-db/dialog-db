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
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError, RuleError};
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::error::TypeError;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::body::TERMS_FORMAT;
use dialog_query::types::Any;
use dialog_query::{
    AttributeDescriptor, AttributeQuery, ConceptDescriptor, ConceptQuery, DeductiveRule,
    InductiveRule, InductiveRuleDescriptor, Negation, Parameters, Premise, Proposition, Statement,
    Term, the,
};
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};
use std::slice::from_ref;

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

/// An inductive rule whose only premise reads an attribute directly fires
/// on it (#1017): invoked through a stack, a command it reads fires it.
async fn fires_on_its_only_premise<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = open(session, peer).await?;
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "out": { "the": "probe/out", "as": "entity:" } } },
        "when": [{
            "assert": { "the": { "symbol:": "cmd.ping/target" }, "cardinality": "many" },
            "where": { "of": var("this"), "is": var("out") }
        }]
    }))?;
    commit(&branch, session, rule).await?;
    let stack = branch.stack().perform(session).await?;
    let target = Value::Entity("doc:1".parse()?);
    let mut ping = Changes::new();
    ping.associate(
        "cmd.ping/target".parse()?,
        thing(),
        target.clone(),
        Cardinality::One,
    );
    stack.invoke(ping).perform(session).await?;
    branch.refresh(session).await?;
    assert_eq!(out(&branch, session).await?, vec![target]);
    Ok(())
}

#[dialog_common::test]
async fn it_fires_an_inductive_rule_on_its_only_premise_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    fires_on_its_only_premise(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_fires_an_inductive_rule_on_its_only_premise_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_an_inductive_rule_on_its_only_premise_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    fires_on_its_only_premise(&session, &peer).await
}

/// A deductive body concluding `probe/out` what `thing/color` of a thing
/// says, beside the premises given.
fn misread(when: &[Json], unless: &[Json]) -> Json {
    let mut premises = vec![json!({
        "assert": { "with": { "out": { "the": "thing/color", "as": "text:" } } },
        "where": { "this": var("this"), "out": var("out") }
    })];
    premises.extend(when.iter().cloned());
    json!({
        "deduce": { "with": { "out": { "the": "probe/out", "as": "text:" } } },
        "when": premises,
        "unless": unless
    })
}

/// A direct read of `the`, its `of` and `in` as given.
fn direct(the: Json, of: Json, layer: Json) -> Json {
    json!({
        "assert": { "the": the, "cardinality": "many" },
        "where": { "of": of, "is": { "?": {} }, "in": layer }
    })
}

/// A rule reading an attribute directly through a constant that names
/// nothing, a `the` that is no relation or an `of` or an `in` that is no
/// entity, is refused as it compiles, under `when` and `unless` alike
/// (#1011): accepted, it failed every read of what it concluded, "Could
/// not convert value to Attribute". Of two such constants the same one is
/// named in either order of the premises.
#[dialog_common::test]
fn it_refuses_a_direct_read_through_a_constant_naming_nothing() -> Result<()> {
    let relation = || json!({ "symbol:": "p/b" });
    let blank = || json!({ "?": {} });
    let refused = |body: Json| {
        serde_json::from_value::<DeductiveRuleDescriptor>(body)
            .expect("a descriptor")
            .compile()
            .map(|rule| rule.this())
    };
    for (slot, read) in [
        ("the", direct(json!("p/b"), var("this"), blank())),
        ("the", direct(json!(5), var("this"), blank())),
        ("of", direct(relation(), json!("no entity"), blank())),
        ("of", direct(relation(), json!(5), blank())),
        ("in", direct(relation(), var("this"), json!("no entity"))),
        ("in", direct(relation(), var("this"), json!(5))),
    ] {
        for body in [misread(from_ref(&read), &[]), misread(&[], from_ref(&read))] {
            let compiled = refused(body);
            assert!(
                matches!(
                    &compiled,
                    Err(TypeError::UnreadableConstant { slot: named, .. }) if named == slot
                ),
                "{read}: {compiled:?}"
            );
        }
        if slot != "the" {
            let mut induced = misread(from_ref(&read), &[]);
            let head = induced["deduce"].take();
            induced = json!({ "assert!": head, "when": induced["when"] });
            let compiled = serde_json::from_value::<InductiveRuleDescriptor>(induced)?
                .compile()
                .map(|rule| rule.this());
            assert!(
                matches!(&compiled, Err(TypeError::UnreadableConstant { slot: named, .. }) if named == slot),
                "{read}: {compiled:?}"
            );
        }
    }

    let (one, other) = (
        direct(relation(), json!(5), blank()),
        direct(json!("p/b"), var("this"), blank()),
    );
    let said: Vec<String> = [[one.clone(), other.clone()], [other, one]]
        .iter()
        .map(|reads| {
            refused(misread(reads, &[]))
                .expect_err("refused")
                .to_string()
        })
        .collect();
    assert_eq!(said[0], said[1], "either order says the same");
    Ok(())
}

/// A peer's rule reading through such a constant, which a release before
/// this one stored, answers nothing and is reported under
/// `dialog.rule/invalid`, and the rest of the branch answers as before: a
/// rule concluding the same relation still derives, where the peer's rule
/// failed every read of it. The branch still commits, and opens afresh.
async fn sets_aside_a_peers_misreading_rule<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let sound: DeductiveRule = serde_json::from_value(misread(&[], &[]))?;
    commit(&branch, session, sound).await?;
    let mut arrived = Changes::new();
    let mut misreading = Vec::new();
    for (name, read) in [
        ("the", direct(json!("p/b"), var("this"), json!({ "?": {} }))),
        (
            "of",
            direct(json!({ "symbol:": "p/b" }), json!(5), json!({ "?": {} })),
        ),
        (
            "in",
            direct(json!({ "symbol:": "p/b" }), var("this"), json!(5)),
        ),
    ] {
        let rule: Entity = format!("rule:misreads-{name}").parse()?;
        let body = serde_ipld_dagcbor::to_vec(&json!({
            "format": TERMS_FORMAT,
            "rule": misread(&[read], &[])
        }))?;
        for (the, is) in [
            ("dialog.rule/source", Value::Bytes(body)),
            (
                "dialog.rule/derives",
                Value::Entity("on:probe/out".parse()?),
            ),
        ] {
            arrived.associate(the.parse()?, rule.clone(), is, Cardinality::Many);
        }
        misreading.push(rule);
    }
    arrive(&branch, session, arrived).await?;
    branch.refresh(session).await?;
    commit(
        &branch,
        session,
        the!("thing/color").of(thing()).is("red".to_string()),
    )
    .await?;

    let reopened = repo.branch("main").open().perform(session).await?;
    for branch in [&branch, &reopened] {
        assert_eq!(
            answers(branch, session, "probe/out").await?,
            vec![(thing(), Value::String("red".into()))]
        );
        let reported = answers(branch, session, "dialog.rule/invalid").await?;
        for rule in &misreading {
            assert!(
                reported.iter().any(|(of, why)| of == rule
                    && matches!(why, Value::String(why) if why.contains("which is no"))),
                "{rule}: {reported:?}"
            );
        }
    }
    Ok(())
}

/// The rows a query of the text under `the` answers.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<(Entity, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(
                json!({ "with": { "text": { "the": the, "as": "text:" } } }),
            )?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| Some((row.entity().clone(), row.source().value_of("text")?.clone())))
        .collect())
}

#[dialog_common::test]
async fn it_sets_aside_a_peers_rule_reading_through_a_constant_naming_nothing_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    sets_aside_a_peers_misreading_rule(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_sets_aside_a_peers_rule_reading_through_a_constant_naming_nothing_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_peers_rule_reading_through_a_constant_naming_nothing_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    sets_aside_a_peers_misreading_rule(&session, &peer).await
}
