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
use dialog_query::definition::text::value;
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

/// Stores `rule`, which reads `watch/marker` and `thing/color`, as the
/// earlier release's engine wrote it (R39): with no entry for the second.
async fn store_without_its_entry<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &InductiveRule,
) -> Result<()> {
    let mut earlier = Changes::new();
    earlier.record(
        "dialog.rule/source".parse()?,
        rule.this(),
        rule.stored(),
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
    commit(branch, session, earlier).await
}

/// Asserted again over facts it goes on matching, a rule stored without an
/// entry is refused as a new one is, and nothing of it is written.
#[dialog_common::test]
async fn it_refuses_a_rule_stored_without_its_entry_that_has_no_end() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let branch = open(&session, &peer).await?;
    let rule = InductiveRule::new(concept("probe/out"), vec![marker(), color()])?;
    store_without_its_entry(&branch, &session, &rule).await?;
    let marked = the!("watch/marker").of(thing()).is("x".to_string());
    commit(&branch, &session, marked).await?;
    let red = the!("thing/color").of(thing()).is("red".to_string());
    commit(&branch, &session, red).await?;

    let again = branch.transaction().assert(rule.clone());
    let refused = again.commit().publish().perform(&session).await;
    assert!(
        matches!(refused, Err(CommitError::EffectHolds { .. })),
        "{refused:?}"
    );
    branch.refresh(&session).await?;
    assert_eq!(out(&branch, &session).await?, vec![]);
    let entries: Vec<_> = branch
        .claims()
        .select(
            Selector::new()
                .the("dialog.rule/on".parse()?)
                .of(rule.this()),
        )
        .perform(&session)
        .await?
        .collect()
        .await;
    assert_eq!(entries.len(), 1, "it is filed as it was");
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
    let written = read(Term::from(the!("probe/out")), Term::var("out"));
    let unwritten = Premise::Unless(Negation(Proposition::Attribute(Box::new(written))));
    let rule = InductiveRule::new(concept("probe/out"), vec![marker(), color(), unwritten])?;
    store_without_its_entry(&branch, &session, &rule).await?;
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
    let body = value(
        "(induce {:when #{(_ dialog/claim-one {:the :watch/marker :of ?0 :is (text ?1)})
                          (_ dialog/claim-many {:the ?2 :of ?0 :is ?3})}
                  :assert #{(_ dialog/claim-many {:the :probe/out :of ?0 :is ?3})}})",
    );
    let rule: Entity = "induce:1:variable-relation".parse()?;
    let mut changes = Changes::new();
    changes.associate(
        "dialog.rule/source".parse()?,
        rule.clone(),
        body,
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
                reason: RuleError::Undecodable { .. },
            }) if *refused == rule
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

/// A rule of `kind`, `deduce` or `assert!`, concluding under `out` what
/// `thing/color` of a thing says, beside the premises given.
fn painted(kind: &str, out: &str, when: &[Json], unless: &[Json]) -> Json {
    let mut premises = vec![json!({
        "assert": { "with": { "out": { "the": "thing/color", "as": "text:" } } },
        "where": { "this": var("this"), "out": var("out") }
    })];
    premises.extend(when.iter().cloned());
    json!({
        kind: { "with": { "out": { "the": out, "as": "text:" } } },
        "when": premises,
        "unless": unless
    })
}

/// Compile a body of either kind, for the entity it is named by.
fn compiled(body: &Json) -> Result<Entity, TypeError> {
    if body.get("deduce").is_some() {
        serde_json::from_value::<DeductiveRuleDescriptor>(body.clone())
            .expect("a deduction's descriptor")
            .compile()
            .map(|rule| rule.this())
    } else {
        serde_json::from_value::<InductiveRuleDescriptor>(body.clone())
            .expect("an induction's descriptor")
            .compile()
            .map(|rule| rule.this())
    }
}

/// A slot of a premise that is read by a value of one type.
struct Slot {
    /// The slot as the error names it.
    name: &'static str,
    /// The premise holding a term in it.
    premise: fn(Json) -> Json,
    /// Whether `unless` takes the premise.
    negates: bool,
    /// Whether the slot takes a variable of the rule: the layer a field
    /// names is the concept's own, and a parameter of it names the rule's.
    joins: bool,
}

/// A direct read of `p/b`, with `held` under `slot` and `spelled` beside
/// what names the relation.
fn direct(slot: &str, held: Json, spelled: Json) -> Json {
    let mut read = json!({
        "assert": { "the": { "symbol:": "p/b" } },
        "where": { "of": var("this"), "is": { "?": {} } }
    });
    for (key, value) in spelled.as_object().expect("a map") {
        read["assert"][key] = value.clone();
    }
    match slot {
        "the" => read["assert"]["the"] = held,
        slot => read["where"][slot] = held,
    }
    read
}

/// A read of the concept of `field`, with `held` under `slot`.
fn read_concept(slot: &str, held: Json, field: Json) -> Json {
    let mut read = json!({
        "assert": { "with": { "x": field } },
        "where": { "this": var("this"), "x": { "?": {} } }
    });
    read["where"][slot] = held;
    read
}

/// Every slot a premise is read by, by the kind of the premise.
fn slots() -> Vec<Slot> {
    fn slot(name: &'static str, premise: fn(Json) -> Json, negates: bool, joins: bool) -> Slot {
        Slot {
            name,
            premise,
            negates,
            joins,
        }
    }
    vec![
        // A direct read of every claim, of the newest, of one or none, and
        // of an entry of a keyed collection.
        slot(
            "the",
            |c| direct("the", c, json!({ "cardinality": "many" })),
            true,
            true,
        ),
        slot(
            "of",
            |c| direct("of", c, json!({ "cardinality": "many" })),
            true,
            true,
        ),
        slot(
            "in",
            |c| direct("in", c, json!({ "cardinality": "many" })),
            true,
            true,
        ),
        slot(
            "cause",
            |c| direct("cause", c, json!({ "cardinality": "many" })),
            true,
            true,
        ),
        slot(
            "the",
            |c| direct("the", c, json!({ "cardinality": "one" })),
            true,
            true,
        ),
        slot(
            "of",
            |c| direct("of", c, json!({ "cardinality": "one" })),
            true,
            true,
        ),
        slot(
            "in",
            |c| direct("in", c, json!({ "cardinality": "one" })),
            true,
            true,
        ),
        slot(
            "cause",
            |c| direct("cause", c, json!({ "cardinality": "one" })),
            true,
            true,
        ),
        slot("of", |c| direct("of", c, optional()), false, true),
        slot("in", |c| direct("in", c, optional()), false, true),
        slot("cause", |c| direct("cause", c, optional()), false, true),
        slot("of", |c| keyed("of", c), false, true),
        slot("in", |c| keyed("in", c), false, true),
        slot("cause", |c| keyed("cause", c), false, true),
        // A concept's entity, the layer a field of it names, a required or
        // an optional one, or one of the concept a field conforms to, and
        // the layer a parameter gives.
        slot(
            "this",
            |c| read_concept("this", c, json!({ "the": "p/c" })),
            true,
            true,
        ),
        slot(
            "in",
            |c| read_concept("x", json!({ "?": {} }), json!({ "the": "p/c", "in": c })),
            true,
            false,
        ),
        slot(
            "in",
            |c| {
                json!({
                    "assert": { "with": {
                        "color": { "the": "thing/color", "as": "text:" },
                        "x": { "the": "p/c", "as": "text:", "optional": true, "in": c }
                    } },
                    "where": { "this": var("this"), "color": var("out"), "x": var("out") }
                })
            },
            true,
            false,
        ),
        slot(
            "in",
            |c| {
                let target = json!({ "with": { "c": { "the": "p/c", "in": c } } });
                let field = json!({ "the": "p/e", "as": "entity:", "conforms": target });
                read_concept("x", json!({ "?": {} }), field)
            },
            true,
            false,
        ),
        slot(
            "in",
            |c| read_concept("at", c, json!({ "the": "p/c", "in": var("at") })),
            true,
            true,
        ),
    ]
}

/// What spells a direct read that answers a row with no value.
fn optional() -> Json {
    json!({ "cardinality": "one", "optional": true })
}

/// A direct read of the entry `c` of a keyed collection.
fn keyed(slot: &str, held: Json) -> Json {
    let collection = json!({ "domain": "p", "keyed": "dictionary" });
    let mut read = direct(
        slot,
        held,
        json!({ "the": collection, "cardinality": "many" }),
    );
    read["where"]["key"] = json!("c");
    read
}

/// A constant that names nothing in a slot a premise is read by is refused
/// as the rule compiles (#1011, #1245): in each such slot, by each kind of
/// premise that has it, under `when` and `unless`, in either kind of rule.
/// Accepted, it failed every read of what the rule concludes, or every
/// commit that wakes it. A constant of the slot's own type compiles, but as
/// the cause of a claim, which no definition says.
///
/// An induction reading a relation that is no constant relation is refused
/// before, as one that names no relation to wake by.
#[dialog_common::test]
fn it_refuses_a_constant_naming_nothing_in_every_slot_a_premise_is_read_by() {
    for (at, slot) in slots().into_iter().enumerate() {
        let constants = [
            json!(5),
            json!("no entity"),
            json!(true),
            json!({ "symbol:": "p/b" }),
            json!({ "bytes:": [1, 2] }),
            json!("thing:1"),
        ];
        let takes = match slot.name {
            "the" => 3,
            "cause" => 4,
            _ => 5,
        };
        for (which, constant) in constants.into_iter().enumerate() {
            // `"thing:1"` is an entity where one goes and a text elsewhere.
            let read = (slot.premise)(constant);
            for kind in ["deduce", "assert!"] {
                for negated in [false, true] {
                    if negated && !slot.negates {
                        continue;
                    }
                    let body = if negated {
                        painted(kind, "probe/out", &[], from_ref(&read))
                    } else {
                        painted(kind, "probe/out", from_ref(&read), &[])
                    };
                    let said = compiled(&body);
                    let expected = if which == takes && slot.name == "cause" {
                        // No definition reads a claim by its cause.
                        matches!(&said, Err(TypeError::NoDefinition { .. }))
                    } else if which == takes
                        && negated
                        && ["optional", "conforms"]
                            .iter()
                            .any(|field| read.to_string().contains(field))
                    {
                        // An `unless` of a field that may be missing beside
                        // another, or of what a field's value conforms to, is
                        // no set of facts of one entity.
                        matches!(&said, Err(TypeError::NoDefinition { .. }))
                    } else if which == takes {
                        said.is_ok()
                    } else if kind == "assert!" && slot.name == "the" {
                        matches!(&said, Err(TypeError::UnnamedRelation { .. }))
                    } else {
                        matches!(
                            &said,
                            Err(TypeError::UnreadableConstant { slot: named, .. })
                                if named == slot.name
                        )
                    };
                    assert!(expected, "slot {at}, {}: {body}: {said:?}", slot.name);
                }
            }
        }
    }
}

/// Of two constants naming nothing the error names the same one in either
/// order of the premises, and prints it as a rule spells it.
#[dialog_common::test]
fn it_names_the_same_constant_in_either_order_of_the_premises() {
    let many = || json!({ "cardinality": "many" });
    let (one, other) = (
        direct("of", json!({ "symbol:": "p/b" }), many()),
        direct("the", json!("p/b"), many()),
    );
    for reads in [[one.clone(), other.clone()], [other, one]] {
        let said = compiled(&painted("deduce", "probe/out", &reads, &[])).expect_err("refused");
        assert_eq!(
            said.to_string(),
            r#"A premise has {"symbol:":"p/b"} as its "of", which is no entity"#
        );
    }
}

/// A value that reaches such a slot through a variable is not seen as the
/// rule compiles: one an equality gives the variable, or a fact. The
/// premise then matches nothing. Under `when` the rule concludes nothing,
/// and under `unless` nothing is denied and it concludes what it reads. No
/// read fails, no commit does, and an unrelated rule answers beside them.
///
/// A relation or a cause that is a variable has no definition, so such a rule
/// is refused as it compiles.
#[dialog_common::test]
async fn it_matches_nothing_by_a_variable_holding_what_a_slot_does_not_take() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let branch = open(&session, &peer).await?;
    let given = [
        json!({ "assert": "==", "where": { "this": var("k"), "is": 5 } }),
        json!({
            "assert": { "the": { "symbol:": "thing/size" }, "cardinality": "many" },
            "where": { "of": var("this"), "is": var("k") }
        }),
    ];
    let mut concluded = Vec::new();
    for slot in slots().into_iter().filter(|slot| slot.joins) {
        let read = (slot.premise)(var("k"));
        if matches!(slot.name, "the" | "cause") {
            let said = compiled(&painted(
                "deduce",
                "probe/out",
                &[given[0].clone(), read],
                &[],
            ));
            assert!(
                matches!(&said, Err(TypeError::NoDefinition { .. })),
                "{}: {said:?}",
                slot.name
            );
            continue;
        }
        for given in &given {
            for kind in ["deduce", "assert!"] {
                for negated in [false, true] {
                    if negated && !slot.negates {
                        continue;
                    }
                    let out = format!("probe/out-{}", concluded.len());
                    let body = if negated {
                        painted(kind, &out, from_ref(given), from_ref(&read))
                    } else {
                        painted(kind, &out, &[given.clone(), read.clone()], &[])
                    };
                    if kind == "deduce" {
                        let rule: DeductiveRule = serde_json::from_value(body.clone())?;
                        commit(&branch, &session, rule).await?;
                    } else {
                        let rule: InductiveRule = serde_json::from_value(body.clone())?;
                        commit(&branch, &session, rule).await?;
                    }
                    concluded.push((out, body, negated));
                }
            }
        }
    }
    let mut facts = Changes::new();
    for (the, is) in [
        ("thing/color", Value::String("red".into())),
        ("thing/size", Value::UnsignedInt(5)),
        ("p/b", Value::String("b".into())),
        ("p/c", Value::String("c".into())),
    ] {
        facts.associate(the.parse()?, thing(), is, Cardinality::Many);
    }
    commit(&branch, &session, facts).await?;
    for (out, body, negated) in concluded {
        let rows = answers(&branch, &session, &out).await?;
        let expected = if negated {
            vec![(thing(), Value::String("red".into()))]
        } else {
            vec![]
        };
        assert_eq!(rows, expected, "{body}");
    }
    Ok(())
}

/// The bodies a peer's rules hold below, each with the entity it is named
/// by. This release refuses to compile them, so it names none: the names
/// were measured with the check that refuses them taken out, where each of
/// the deductions fails every read of `probe/out` over the facts below, and
/// each of the inductions the commit that wakes it.
fn misreading() -> Vec<(&'static str, Json)> {
    let many = || json!({ "cardinality": "many" });
    vec![
        (
            "rule:6mZAUFU1RwjVstgg4fKENstSGiP5ioSUGkUQ6rBo2ujT",
            painted(
                "deduce",
                "probe/out",
                &[direct("the", json!("p/b"), many())],
                &[],
            ),
        ),
        (
            "rule:DXP8aTj9JW1cRVRWkAmGzSMKypJhHv6nhbWiC1eaSPyS",
            painted(
                "deduce",
                "probe/out",
                &[json!({
                    "assert": { "the": { "symbol:": "p/b" }, "cardinality": "one" },
                    "where": { "of": var("this"), "is": "red", "cause": 5 }
                })],
                &[],
            ),
        ),
        (
            "rule:2ZCpDfMVqsrDCwv9MGHF73QmGGkR8Bz9efmEHXKs7pt7",
            painted(
                "deduce",
                "probe/out",
                &[read_concept("this", json!(5), json!({ "the": "p/c" }))],
                &[],
            ),
        ),
        (
            "rule:vECTxsGLsfSioo6kxDPLozJoQYDZRN9iHuDoNSRoNwY",
            painted(
                "assert!",
                "probe/out",
                &[direct("of", json!(5), many())],
                &[],
            ),
        ),
        (
            "rule:Ctjd9HzXGpQVBujxMZYTk7dREJ3s9jxThiyLTJQCmYvA",
            painted(
                "assert!",
                "probe/out",
                &[direct("in", json!(5), many())],
                &[],
            ),
        ),
        (
            "rule:AZHUfixmw1gEXvs3xaxaJAbJPM7MD7YAxgqCjSwVA8i8",
            painted(
                "assert!",
                "probe/out",
                &[read_concept(
                    "x",
                    json!({ "?": {} }),
                    json!({ "the": "p/c", "in": 5 }),
                )],
                &[],
            ),
        ),
    ]
}

/// A peer's rules reading through such constants, which a release before
/// this one stored, answer nothing and are reported under
/// `dialog.rule/invalid`, each stored under its own identity with the
/// index entries that release wrote. The rest of the branch answers as
/// before: a rule concluding the same relation still derives, a commit of
/// what the peer's rules read lands, one of an unrelated relation too, and
/// the branch opens afresh.
async fn sets_aside_a_peers_misreading_rule<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let sound: DeductiveRule = serde_json::from_value(painted("deduce", "probe/out", &[], &[]))?;
    commit(&branch, session, sound).await?;
    let mut arrived = Changes::new();
    for (rule, body) in misreading() {
        let rule: Entity = rule.parse()?;
        let source = serde_ipld_dagcbor::to_vec(&json!({ "format": TERMS_FORMAT, "rule": body }))?;
        let deduces = body.get("deduce").is_some();
        let (concludes, wakes) = if deduces {
            ("dialog.rule/derives", "dialog.rule/reads")
        } else {
            ("dialog.rule/induces", "dialog.rule/on")
        };
        for (the, is) in [
            ("dialog.rule/source", Value::Bytes(source)),
            (concludes, Value::Entity("on:probe/out".parse()?)),
            (wakes, Value::Entity("on:thing/color".parse()?)),
            (wakes, Value::Entity("on:p/b".parse()?)),
            (wakes, Value::Entity("on:p/c".parse()?)),
        ] {
            arrived.associate(the.parse()?, rule.clone(), is, Cardinality::Many);
        }
    }
    arrive(&branch, session, arrived).await?;
    branch.refresh(session).await?;
    for the in ["thing/color", "p/b", "p/c", "other/relation"] {
        let mut facts = Changes::new();
        let is = Value::String("red".into());
        facts.associate(the.parse()?, thing(), is, Cardinality::Many);
        commit(&branch, session, facts).await?;
    }

    let reopened = repo.branch("main").open().perform(session).await?;
    for branch in [&branch, &reopened] {
        for the in ["probe/out", "other/relation"] {
            assert_eq!(
                answers(branch, session, the).await?,
                vec![(thing(), Value::String("red".into()))],
                "{the}"
            );
        }
        let reported = answers(branch, session, "dialog.rule/invalid").await?;
        for (rule, body) in misreading() {
            let rule: Entity = rule.parse()?;
            assert!(
                reported.iter().any(|(of, why)| *of == rule
                    && matches!(why, Value::String(why) if why.contains("which is no"))),
                "{body}: {reported:?}"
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
