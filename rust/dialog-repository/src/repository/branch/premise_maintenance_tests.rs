//! A subscription over a premise query is maintained as the rule its body
//! is: a commit that touches what it read re-derives the entities the
//! change reaches, found by the same delta join a rule's are, and never
//! evaluates the whole query again. Run through a branch and through a
//! stack with facts in its `session:` layer, on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Composite, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::Output as _;
use dialog_query::attribute::Relation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::concept::descriptor::ConceptDescriptor;
use dialog_query::negation::Negation;
use dialog_query::query::{PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, Parameters, Premise, Proposition, Term};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Stack, session_layer};

fn entity(name: &str) -> Entity {
    name.parse().expect("an entity")
}

fn text(value: &str) -> Value {
    Value::String(value.to_string())
}

fn fact(the: &str, of: &Entity, is: Value) -> AttributeStatement {
    AttributeStatement {
        the: Relation::from(the.parse::<dialog_corpus::Relation>().expect("a relation")),
        of: of.clone(),
        is,
        cardinality: None,
    }
}

/// A read of `the` (typed `kind`), the entity bound to `of` and the value
/// to `is`.
fn read(the: &str, kind: &str, of: &str, is: &str) -> Result<Premise> {
    let proposition: Proposition = serde_json::from_value(json!({
        "assert": { "with": { "value": { "the": the, "as": kind, "cardinality": "many" } } },
        "where": { "this": { "?": { "name": of } }, "value": { "?": { "name": is } } }
    }))?;
    Ok(Premise::Assert(proposition.conformed()))
}

/// The name of the company that employs each person: a body joining two
/// entities, its rows about the person.
fn employers() -> Result<PremiseQuery> {
    Ok(PremiseQuery::new(
        vec![
            read("person/employer", "entity:", "this", "company")?,
            read("company/name", "text:", "company", "employer")?,
        ],
        ["employer"],
    )?
    .this("this")?)
}

/// Each row as `(person, employer)`, sorted.
fn pairs(rows: &[PremiseRow]) -> Vec<(Entity, Value)> {
    let mut pairs: Vec<(Entity, Value)> = rows
        .iter()
        .map(|row| {
            (
                row.entity().cloned().expect("a person"),
                row.get("employer").cloned().expect("an employer"),
            )
        })
        .collect();
    pairs.sort_by(|left, right| format!("{left:?}").cmp(&format!("{right:?}")));
    pairs
}

/// One commit of the sequence: what it asserts and retracts, whether into
/// the stack's `session:` layer, and what it is.
struct Step {
    what: &'static str,
    asserted: Vec<AttributeStatement>,
    retracted: Vec<AttributeStatement>,
    in_session: bool,
}

fn step(
    what: &'static str,
    asserted: Vec<AttributeStatement>,
    retracted: Vec<AttributeStatement>,
) -> Step {
    Step {
        what,
        asserted,
        retracted,
        in_session: false,
    }
}

/// A fact added on each side of the join, a rename of the joined
/// company (which employs two people, so one change moves two heads), a retraction that removes a row's last derivation, and a
/// commit the query never read.
fn the_sequence(in_session: bool) -> Vec<Step> {
    let (bob, acme, initech) = (entity("id:bob"), entity("id:acme"), entity("id:initech"));
    let mut steps = vec![
        step(
            "an employer with no name yet",
            vec![fact(
                "person/employer",
                &bob,
                Value::Entity(initech.clone()),
            )],
            vec![],
        ),
        step(
            "the employer's name",
            vec![fact("company/name", &initech, text("Initech"))],
            vec![],
        ),
        step(
            "a rename of the joined company",
            vec![fact("company/name", &acme, text("Acme Corp"))],
            vec![fact("company/name", &acme, text("Acme"))],
        ),
        step(
            "the last derivation of a row retracted",
            vec![],
            vec![fact("person/employer", &bob, Value::Entity(initech))],
        ),
        step(
            "a commit the query never read",
            vec![fact("unread/noise", &entity("id:noise"), text("noise"))],
            vec![],
        ),
    ];
    for step in &mut steps {
        step.in_session = in_session;
    }
    steps
}

/// What each step must leave: the rows a fresh select gives. Alice and
/// Carol both work at Acme, so its rename moves the rows of two heads.
fn expected() -> Vec<Vec<(Entity, Value)>> {
    let (alice, bob, carol) = (entity("id:alice"), entity("id:bob"), entity("id:carol"));
    vec![
        vec![(alice.clone(), text("Acme")), (carol.clone(), text("Acme"))],
        vec![
            (alice.clone(), text("Acme")),
            (bob.clone(), text("Initech")),
            (carol.clone(), text("Acme")),
        ],
        vec![
            (alice.clone(), text("Acme Corp")),
            (bob, text("Initech")),
            (carol.clone(), text("Acme Corp")),
        ],
        vec![
            (alice.clone(), text("Acme Corp")),
            (carol.clone(), text("Acme Corp")),
        ],
        vec![(alice, text("Acme Corp")), (carol, text("Acme Corp"))],
    ]
}

async fn seeded<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<Branch> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let (alice, carol, acme) = (entity("id:alice"), entity("id:carol"), entity("id:acme"));
    branch
        .transaction()
        .assert(fact("person/employer", &alice, Value::Entity(acme.clone())))
        .assert(fact("person/employer", &carol, Value::Entity(acme.clone())))
        .assert(fact("company/name", &acme, text("Acme")))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(branch)
}

/// Through a branch: every commit to its tree.
async fn through_a_branch<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let query = employers()?;
    let mut subscription = branch.subscribe(query.clone());
    subscription.poll(operator).await?.expect("the first poll");
    assert_eq!(subscription.recomputes(), 1);
    for (step, expected) in the_sequence(false).into_iter().zip(expected()) {
        let mut transaction = branch.transaction();
        for statement in step.asserted {
            transaction = transaction.assert(statement);
        }
        for statement in step.retracted {
            transaction = transaction.retract(statement);
        }
        transaction.commit().publish().perform(operator).await?;
        subscription.poll(operator).await?;
        let fresh: Vec<PremiseRow> = branch
            .select(query.clone())
            .perform(operator)
            .try_vec()
            .await?;
        assert_eq!(pairs(&fresh), expected, "{}: a fresh select", step.what);
        assert_eq!(
            pairs(subscription.results()),
            expected,
            "{}: the subscription equals a fresh select",
            step.what
        );
        assert_eq!(
            subscription.recomputes(),
            1,
            "{}: maintained, not evaluated again whole",
            step.what
        );
    }
    Ok(())
}

/// Through a stack, every fact of the sequence written into its
/// `session:` layer, over facts the primary holds.
async fn through_a_stack<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let branch = seeded(operator, peer).await?;
    let stack: Stack = branch.stack().perform(operator).await?;
    let query = employers()?;
    let mut subscription = stack.subscription(query.clone());
    subscription.poll(operator).await?.expect("the first poll");
    assert_eq!(subscription.recomputes(), 1);
    for (step, expected) in the_sequence(true).into_iter().zip(expected()) {
        assert!(step.in_session);
        let mut transaction = stack.transaction();
        for statement in step.asserted {
            transaction = transaction.assert(statement.at(session_layer()));
        }
        for statement in step.retracted {
            transaction = transaction.retract(statement.at(session_layer()));
        }
        transaction.commit().publish().perform(operator).await?;
        branch.refresh(operator).await?;
        subscription.poll(operator).await?;
        let fresh: Vec<PremiseRow> = stack
            .query()
            .select(query.clone())
            .perform(operator)
            .try_vec()
            .await?;
        assert_eq!(pairs(&fresh), expected, "{}: a fresh select", step.what);
        assert_eq!(
            pairs(subscription.results()),
            expected,
            "{}: the subscription equals a fresh select",
            step.what
        );
        assert_eq!(
            subscription.recomputes(),
            1,
            "{}: maintained, not evaluated again whole",
            step.what
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_maintains_a_premise_query_through_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    through_a_branch(&operator, &peer).await
}

#[dialog_common::test]
async fn it_maintains_a_premise_query_through_a_stack_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    through_a_stack(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_maintains_a_premise_query_through_a_volatile_branch` pins the same
/// sequence there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_maintains_a_premise_query_through_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    through_a_branch(&operator, &peer).await
}

/// Native only, as above; the web run of
/// `it_maintains_a_premise_query_through_a_stack_on_a_volatile_branch`
/// pins the same sequence there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_maintains_a_premise_query_through_a_stack_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    through_a_stack(&operator, &peer).await
}

/// A premise query that names no entity keeps all its rows under one:
/// there is nothing to restrict to, so a touched commit evaluates it
/// again whole, and it stays equal to a fresh select.
#[dialog_common::test]
async fn it_evaluates_a_premise_query_with_no_entity_again_whole() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let branch = seeded(&operator, &peer).await?;
    let query = PremiseQuery::new(
        vec![
            read("person/employer", "entity:", "person", "company")?,
            read("company/name", "text:", "company", "employer")?,
        ],
        ["employer"],
    )?;
    let mut subscription = branch.subscribe(query.clone());
    subscription.poll(&operator).await?.expect("the first poll");
    let acme = entity("id:acme");
    branch
        .transaction()
        .retract(fact("company/name", &acme, text("Acme")))
        .assert(fact("company/name", &acme, text("Acme Corp")))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    subscription
        .poll(&operator)
        .await?
        .expect("a rename moves the row");
    assert_eq!(subscription.recomputes(), 2);
    let values = |rows: &[PremiseRow]| -> Vec<Value> {
        rows.iter()
            .filter_map(|row| row.get("employer").cloned())
            .collect()
    };
    let fresh: Vec<PremiseRow> = branch.select(query).perform(&operator).try_vec().await?;
    assert_eq!(values(subscription.results()), values(&fresh));
    // One row for each of Alice and Carol, both employed by Acme.
    assert_eq!(values(&fresh), vec![text("Acme Corp"), text("Acme Corp")]);
    Ok(())
}

/// `twin/deduced` concluded from `twin/source`, laid over a subscription
/// and stored nowhere.
fn copying() -> Result<DeductiveRule> {
    let field = |the: &str| json!({ "the": the, "cardinality": "many" });
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "value": field("twin/deduced") } },
        "when": [{
            "assert": { "with": { "value": field("twin/source") } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "value" } }
            }
        }]
    }))?;
    Ok(rule.compile()?)
}

/// Each entity's `twin/deduced`, read through the concept the laid rule
/// concludes: a body whose one premise only that rule derives.
fn through_the_laid_rule() -> Result<PremiseQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "value": { "the": "twin/deduced", "cardinality": "many" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let concept = ConceptQuery { predicate, terms };
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Concept(concept))],
        ["value"],
    )?
    .this("this")?)
}

/// A premise query whose body reads a concept only a rule laid over the
/// subscription concludes (#926) is maintained through that rule: a
/// commit of a fact the rule reads reaches the row it derives, and the
/// query is not evaluated again whole.
#[dialog_common::test]
async fn it_maintains_a_premise_query_through_a_rule_laid_over_it() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let (alice, bob) = (entity("id:alice"), entity("id:bob"));
    branch
        .transaction()
        .assert(fact("twin/source", &alice, text("hello")))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let mut subscription = branch.subscribe(through_the_laid_rule()?).with(copying()?);
    subscription.poll(&operator).await?.expect("the first poll");
    let values = |rows: &[PremiseRow]| {
        let mut values: Vec<(Entity, Value)> = rows
            .iter()
            .filter_map(|row| Some((row.entity()?.clone(), row.get("value")?.clone())))
            .collect();
        values.sort_by(|left, right| format!("{left:?}").cmp(&format!("{right:?}")));
        values
    };
    assert_eq!(
        values(subscription.results()),
        vec![(alice.clone(), text("hello"))]
    );

    branch
        .transaction()
        .assert(fact("twin/source", &bob, text("world")))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    subscription.poll(&operator).await?;
    assert_eq!(
        values(subscription.results()),
        vec![(alice, text("hello")), (bob, text("world"))],
        "the row the laid rule derives for the new fact"
    );
    assert_eq!(
        subscription.recomputes(),
        1,
        "maintained through the laid rule, not evaluated again whole"
    );
    Ok(())
}

/// The employer of each person whose company is not closed: a body that
/// joins two entities and negates a claim of the joined one.
fn open_employers() -> Result<PremiseQuery> {
    let closed: Proposition = serde_json::from_value(json!({
        "assert": { "with": { "value": { "the": "company/closed", "as": "boolean:", "cardinality": "many" } } },
        "where": { "this": { "?": { "name": "company" } }, "value": true }
    }))?;
    Ok(PremiseQuery::new(
        vec![
            read("person/employer", "entity:", "this", "company")?,
            read("company/name", "text:", "company", "employer")?,
            Premise::Unless(Negation(closed.conformed())),
        ],
        ["employer"],
    )?
    .this("this")?)
}

/// Under `unless`: closing a company takes away the rows of the people it
/// employs, and reopening it brings them back, each maintained (no whole
/// evaluation) and equal to a fresh select.
#[dialog_common::test]
async fn it_maintains_a_premise_query_under_a_negated_claim_of_a_joined_entity() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let branch = seeded(&operator, &peer).await?;
    let (alice, carol, acme) = (entity("id:alice"), entity("id:carol"), entity("id:acme"));
    let open = vec![(alice, text("Acme")), (carol, text("Acme"))];
    let query = open_employers()?;
    let mut subscription = branch.subscribe(query.clone());
    subscription.poll(&operator).await?.expect("the first poll");
    assert_eq!(pairs(subscription.results()), open);

    let closed = || fact("company/closed", &acme, Value::Boolean(true));
    for (what, close, expected) in [
        ("closed", true, Vec::new()),
        ("reopened", false, open.clone()),
    ] {
        let transaction = branch.transaction();
        let transaction = if close {
            transaction.assert(closed())
        } else {
            transaction.retract(closed())
        };
        transaction.commit().publish().perform(&operator).await?;
        subscription.poll(&operator).await?;
        let fresh: Vec<PremiseRow> = branch
            .select(query.clone())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(pairs(&fresh), expected, "{what}: a fresh select");
        assert_eq!(pairs(subscription.results()), expected, "{what}");
        assert_eq!(subscription.recomputes(), 1, "{what}: maintained");
    }
    Ok(())
}

/// A read of a keyed collection's entries, at the key `key` or at each key,
/// and one of a value taken apart by a pattern, are premises the planner
/// lowers to attribute reads. A live query of one follows each write, as a
/// fresh one does: it is maintained by what the planner reads, not by the
/// premise as it is written.
async fn follows_lowered_reads<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let variable = |name: &str| json!({ "?": { "name": name } });
    let entry = |key: serde_json::Value| {
        json!({
            "assert": {
                "the": { "domain": "list.entry", "keyed": "dictionary" },
                "cardinality": "many"
            },
            "where": { "of": variable("this"), "is": variable("value"), "key": key }
        })
    };
    let taken_apart = json!({
        "assert": { "the": { "symbol:": "list/record" }, "cardinality": "many" },
        "where": {
            "of": variable("this"),
            "is": { "match": { "map": [[{ "text:": "at" }, variable("value")]] } }
        }
    });
    let branch = test_repo(operator, peer)
        .await
        .branch("main")
        .open()
        .perform(operator)
        .await?;
    let record = |at: &str| -> Result<Value> {
        Ok(Value::Composite(Composite::map([(text("at"), text(at))])?))
    };
    let (one, two) = (entity("list:1"), entity("list:2"));
    let writes = [
        fact("list.entry/a", &one, text("first")),
        fact("list.entry/b", &one, text("second")),
        fact("list/record", &one, record("third")?),
        fact("list.entry/a", &two, text("fourth")),
        fact("list/record", &two, record("fifth")?),
        fact("other.entry/a", &two, text("none of them")),
    ];
    let mut live = Vec::new();
    for (premise, answers) in [
        (entry(json!({ "text:": "a" })), 2),
        (entry(variable("key")), 3),
        (taken_apart, 2),
    ] {
        let premise = Premise::Assert(serde_json::from_value::<Proposition>(premise)?);
        let query = PremiseQuery::new(vec![premise], ["value"])?.this("this")?;
        let mut standing = branch.subscribe(query.clone());
        standing.poll(operator).await?;
        live.push((query, standing, answers));
    }
    let rows = |rows: &[PremiseRow]| {
        let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
        rows.sort();
        rows
    };
    for write in writes {
        let what = format!("{} of {}", write.the, write.of);
        branch
            .transaction()
            .assert(write)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        for (query, standing, _) in &mut live {
            standing.poll(operator).await?;
            let fresh = branch
                .query()
                .select(query.clone())
                .perform(operator)
                .try_vec()
                .await?;
            assert_eq!(rows(standing.results()), rows(&fresh), "after {what}");
        }
    }
    for (query, standing, answers) in &live {
        assert_eq!(standing.results().len(), *answers, "{query:?}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_the_writes_a_lowered_read_answers_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    follows_lowered_reads(&operator, &peer).await
}

/// The same on the filesystem provider, which wasm has none of: there
/// `it_follows_the_writes_a_lowered_read_answers_on_a_volatile_branch` covers
/// it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_the_writes_a_lowered_read_answers_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    follows_lowered_reads(&operator, &peer).await
}
