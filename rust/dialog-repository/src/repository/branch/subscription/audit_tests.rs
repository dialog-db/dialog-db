//! Probes of incremental view maintenance, by query shape.
//!
//! Each probe subscribes one query shape, then runs a sequence of
//! commits: one the query never read, one that adds a row, one that
//! changes a row, and one that takes away the last derivation of a row.
//! After each it records which path the poll took, read from the
//! subscription's own counters ([`Subscription::recomputes`],
//! [`Subscription::maintenances`]) and from the rows its fact scans gave
//! ([`Subscription::rows_read`]), and checks the subscription equals a
//! fresh select. The assertions pin what the engine does today, maintained
//! or not, so a probe that starts to fail says a shape moved.
//!
//! What they found is written up in `research/ivm-audit/audit.md`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::fmt::Debug;

use super::Subscription;
use crate::helpers::test_repo;
use crate::{Branch, Stack, session_layer};
use dialog_corpus::{Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, Session};
use dialog_query::attribute::Relation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::{Application, PremiseQuery};
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, ConceptDescriptor, ConceptQuery, Conclusion, DeductiveRule, Fold, Output as _,
    Parameters, Premise, Proposition, Term,
};
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

type Operator = Peer<VolatileSpace, Session>;

/// Which path a poll took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Took {
    /// The poll found nothing it read had moved: no evaluation.
    Skipped,
    /// The poll re-derived the touched entities only.
    Maintained,
    /// The poll evaluated the whole query again.
    Recomputed,
}

/// What one poll did: its path, the rows its fact scans gave, and the
/// number of rows its delta carried.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Polled {
    took: Took,
    rows_read: usize,
    moved: usize,
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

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
        cause: None,
        cardinality: None,
    }
}

/// A read of `the` (typed `kind`), `this` bound to `of`, `value` to `is`.
fn read(the: &str, kind: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { "value": { "the": the, "as": kind, "cardinality": "many" } } },
        "where": { "this": var(of), "value": var(is) }
    })
}

fn compile(rule: Json) -> DeductiveRule {
    serde_json::from_value::<DeductiveRuleDescriptor>(rule)
        .expect("descriptor parses")
        .compile()
        .expect("rule compiles")
}

fn descriptor(with: Json) -> ConceptDescriptor {
    serde_json::from_value(json!({ "with": with })).expect("descriptor parses")
}

/// A query of `descriptor`, each parameter bound to the named variable.
fn applied(descriptor: &ConceptDescriptor, terms: &[(&str, &str)]) -> ConceptQuery {
    let mut parameters = Parameters::new();
    for (param, variable) in terms {
        parameters.insert((*param).to_string(), Term::<Any>::var(*variable));
    }
    ConceptQuery {
        terms: parameters,
        predicate: descriptor.clone(),
    }
}

fn premise(proposition: Json) -> Premise {
    let proposition: Proposition = serde_json::from_value(proposition).expect("proposition parses");
    Premise::Assert(proposition.conformed())
}

async fn opened() -> anyhow::Result<(Operator, Branch)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    Ok((operator, branch))
}

/// Commit `asserted` and `retracted` to `branch`, with `rules` installed.
async fn commit(
    branch: &Branch,
    operator: &Operator,
    rules: &[DeductiveRule],
    asserted: Vec<AttributeStatement>,
    retracted: Vec<AttributeStatement>,
) -> anyhow::Result<()> {
    let mut transaction = branch.transaction();
    for rule in rules {
        transaction = transaction.assert(rule);
    }
    for statement in asserted {
        transaction = transaction.assert(statement);
    }
    for statement in retracted {
        transaction = transaction.retract(statement);
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(())
}

/// Whether `left` and `right` hold the same rows, as multisets.
fn same<T: PartialEq>(left: &[T], right: &[T]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut unmatched: Vec<&T> = right.iter().collect();
    for row in left {
        match unmatched.iter().position(|other| *other == row) {
            Some(at) => {
                unmatched.swap_remove(at);
            }
            None => return false,
        }
    }
    true
}

/// Poll `subscription` once and classify the path it took; then check
/// its rows equal `fresh`, a select of the same query now.
async fn polled<Q>(
    subscription: &mut Subscription<Q>,
    operator: &Operator,
    fresh: Vec<Q::Conclusion>,
) -> anyhow::Result<Polled>
where
    Q: Application + Clone + dialog_common::ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + Debug + dialog_common::ConditionalSync,
{
    let (recomputes, maintenances) = (subscription.recomputes(), subscription.maintenances());
    let read_before = subscription.rows_read().unwrap_or(0);
    let delta = subscription.poll(operator).await?;
    let took = match (
        subscription.recomputes() - recomputes,
        subscription.maintenances() - maintenances,
    ) {
        (0, 0) => Took::Skipped,
        (0, 1) => Took::Maintained,
        (1, 0) => Took::Recomputed,
        other => anyhow::bail!("one poll took two paths: {other:?}"),
    };
    assert_eq!(
        took == Took::Skipped,
        delta.is_none(),
        "a poll reports a delta exactly when it evaluated"
    );
    assert!(
        same(subscription.results(), &fresh),
        "the subscription equals a fresh select:\n kept {:?}\n fresh {:?}",
        subscription.results(),
        fresh
    );
    Ok(Polled {
        took,
        rows_read: subscription.rows_read().unwrap_or(0) - read_before,
        moved: delta.map_or(0, |delta| delta.asserted.len() + delta.retracted.len()),
    })
}

async fn fresh<Q>(
    branch: &Branch,
    operator: &Operator,
    query: &Q,
) -> anyhow::Result<Vec<Q::Conclusion>>
where
    Q: Application,
{
    Ok(branch
        .select(query.clone())
        .perform(operator)
        .try_vec()
        .await?)
}

async fn fresh_in<Q>(
    stack: &Stack,
    operator: &Operator,
    query: &Q,
) -> anyhow::Result<Vec<Q::Conclusion>>
where
    Q: Application,
{
    Ok(stack
        .query()
        .select(query.clone())
        .perform(operator)
        .try_vec()
        .await?)
}

/// Print a probe's steps, so a run of the probes is the table's evidence.
fn report(shape: &str, steps: &[(&str, Polled)]) {
    for (step, polled) in steps {
        println!(
            "PROBE {shape} | {step} | {:?} | rows read {} | rows moved {}",
            polled.took, polled.rows_read, polled.moved
        );
    }
}

/// The takes of each step, for one assertion per probe.
fn took(steps: &[(&str, Polled)]) -> Vec<Took> {
    steps.iter().map(|(_, polled)| polled.took).collect()
}

/// A shape's standard sequence over a branch: the first poll, a commit
/// outside what the query reads, then each commit of `changes` in turn.
async fn sequence<Q>(
    branch: &Branch,
    operator: &Operator,
    query: Q,
    changes: Vec<(
        &'static str,
        Vec<AttributeStatement>,
        Vec<AttributeStatement>,
    )>,
) -> anyhow::Result<Vec<(&'static str, Polled)>>
where
    Q: Application + Clone + dialog_common::ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + Debug + dialog_common::ConditionalSync,
{
    let mut subscription = branch.subscribe(query.clone()).counting();
    let mut steps = Vec::new();
    let first = fresh(branch, operator, &query).await?;
    steps.push((
        "first poll",
        polled(&mut subscription, operator, first).await?,
    ));
    commit(
        branch,
        operator,
        &[],
        vec![fact("unread/noise", &entity("id:noise"), text("noise"))],
        vec![],
    )
    .await?;
    let now = fresh(branch, operator, &query).await?;
    steps.push((
        "unrelated commit",
        polled(&mut subscription, operator, now).await?,
    ));
    for (label, asserted, retracted) in changes {
        commit(branch, operator, &[], asserted, retracted).await?;
        let now = fresh(branch, operator, &query).await?;
        steps.push((label, polled(&mut subscription, operator, now).await?));
    }
    Ok(steps)
}

use Took::{Maintained, Recomputed, Skipped};

/// An attribute query: `?e person/name ?n`.
#[dialog_common::test]
async fn probe_an_attribute_query() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (alice, bob) = (entity("id:alice"), entity("id:bob"));
    commit(
        &branch,
        &operator,
        &[],
        vec![fact("person/name", &alice, text("Alice"))],
        vec![],
    )
    .await?;
    let query = AttributeQuery::new(
        Term::from(dialog_query::the!("person/name")),
        Term::<Entity>::var("e"),
        Term::<Any>::var("n"),
        Term::blank(),
        None,
    );
    let steps = sequence(
        &branch,
        &operator,
        query,
        vec![
            (
                "add a row",
                vec![fact("person/name", &bob, text("Bob"))],
                vec![],
            ),
            (
                "change a row",
                vec![fact("person/name", &bob, text("Robert"))],
                vec![fact("person/name", &bob, text("Bob"))],
            ),
            (
                "retract a row",
                vec![],
                vec![fact("person/name", &bob, text("Robert"))],
            ),
        ],
    )
    .await?;
    report("attribute query", &steps);
    assert_eq!(
        took(&steps),
        [Recomputed, Skipped, Maintained, Maintained, Maintained]
    );
    Ok(())
}

/// A concept query over two stored fields.
#[dialog_common::test]
async fn probe_a_concept_over_stored_fields() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (alice, bob) = (entity("id:alice"), entity("id:bob"));
    let person = descriptor(json!({
        "name": { "the": "person/name", "as": "text:" },
        "age": { "the": "person/age", "as": "natural:" }
    }));
    commit(
        &branch,
        &operator,
        &[],
        vec![
            fact("person/name", &alice, text("Alice")),
            fact("person/age", &alice, Value::UnsignedInt(30)),
        ],
        vec![],
    )
    .await?;
    let query = applied(
        &person,
        &[("this", "this"), ("name", "name"), ("age", "age")],
    );
    let steps = sequence(
        &branch,
        &operator,
        query,
        vec![
            (
                "add a row",
                vec![
                    fact("person/name", &bob, text("Bob")),
                    fact("person/age", &bob, Value::UnsignedInt(40)),
                ],
                vec![],
            ),
            (
                "change a row",
                vec![fact("person/age", &bob, Value::UnsignedInt(41))],
                vec![fact("person/age", &bob, Value::UnsignedInt(40))],
            ),
            (
                "retract a row",
                vec![],
                vec![fact("person/name", &bob, text("Bob"))],
            ),
        ],
    )
    .await?;
    report("concept over stored fields", &steps);
    assert_eq!(
        took(&steps),
        [Recomputed, Skipped, Maintained, Maintained, Maintained]
    );
    Ok(())
}

/// `doc/label` of a document is its `doc/title`.
fn label_rule() -> DeductiveRule {
    compile(json!({
        "deduce": { "with": { "label": { "the": "doc/label", "as": "text:" } } },
        "when": [read("doc/title", "text:", "this", "label")]
    }))
}

fn label_query() -> ConceptQuery {
    let labelled = descriptor(json!({ "label": { "the": "doc/label", "as": "text:" } }));
    applied(&labelled, &[("this", "this"), ("label", "label")])
}

/// A concept derived by one deductive rule.
#[dialog_common::test]
async fn probe_a_concept_derived_by_one_rule() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (notes, draft) = (entity("doc:notes"), entity("doc:draft"));
    commit(
        &branch,
        &operator,
        &[label_rule()],
        vec![fact("doc/title", &notes, text("Notes"))],
        vec![],
    )
    .await?;
    let steps = sequence(
        &branch,
        &operator,
        label_query(),
        vec![
            (
                "add a row",
                vec![fact("doc/title", &draft, text("Draft"))],
                vec![],
            ),
            (
                "change a row",
                vec![fact("doc/title", &draft, text("Draft 2"))],
                vec![fact("doc/title", &draft, text("Draft"))],
            ),
            (
                "retract the last derivation",
                vec![],
                vec![fact("doc/title", &draft, text("Draft 2"))],
            ),
        ],
    )
    .await?;
    report("one deductive rule", &steps);
    assert_eq!(
        took(&steps),
        [Recomputed, Skipped, Maintained, Maintained, Maintained]
    );
    Ok(())
}

/// `view/employer-name` of a person is the name of the company that
/// employs them: a rule joining two entities, concluding for the person.
fn employer_rule() -> DeductiveRule {
    compile(json!({
        "deduce": { "with": { "employer": { "the": "view/employer-name", "as": "text:" } } },
        "when": [
            read("person/employer", "entity:", "this", "company"),
            read("company/name", "text:", "company", "employer")
        ]
    }))
}

fn employer_query() -> ConceptQuery {
    let employed =
        descriptor(json!({ "employer": { "the": "view/employer-name", "as": "text:" } }));
    applied(&employed, &[("this", "this"), ("employer", "employer")])
}

/// The join's commits: a fact added on each side, a rename of the joined
/// entity, and a retraction that removes the last derivation.
fn join_changes() -> Vec<(
    &'static str,
    Vec<AttributeStatement>,
    Vec<AttributeStatement>,
)> {
    let (bob, acme, initech) = (entity("id:bob"), entity("id:acme"), entity("id:initech"));
    vec![
        (
            "add the person side",
            vec![fact(
                "person/employer",
                &bob,
                Value::Entity(initech.clone()),
            )],
            vec![],
        ),
        (
            "add the company side",
            vec![fact("company/name", &initech, text("Initech"))],
            vec![],
        ),
        (
            "rename the joined company",
            vec![fact("company/name", &acme, text("Acme Corp"))],
            vec![fact("company/name", &acme, text("Acme"))],
        ),
        (
            "retract the last derivation",
            vec![],
            vec![fact("person/employer", &bob, Value::Entity(initech))],
        ),
    ]
}

async fn join_fixture(
    branch: &Branch,
    operator: &Operator,
    rules: &[DeductiveRule],
) -> anyhow::Result<()> {
    let (alice, acme) = (entity("id:alice"), entity("id:acme"));
    commit(
        branch,
        operator,
        rules,
        vec![
            fact("person/employer", &alice, Value::Entity(acme.clone())),
            fact("company/name", &acme, text("Acme")),
        ],
        vec![],
    )
    .await
}

/// A concept derived by a rule joining two entities.
#[dialog_common::test]
async fn probe_a_rule_joining_two_entities() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    join_fixture(&branch, &operator, &[employer_rule()]).await?;
    let steps = sequence(&branch, &operator, employer_query(), join_changes()).await?;
    report("rule joining two entities", &steps);
    // The person side alone, an employer with no name yet, is outside the
    // cover: the first evaluation read `person/employer` by the value of
    // each company it had read a name of, so a new employer of a company
    // with no name lands in no range it read, and moves no row.
    assert_eq!(
        took(&steps),
        [
            Recomputed, Skipped, Skipped, Maintained, Maintained, Maintained
        ]
    );
    Ok(())
}

/// The same join asked as a premise query, `this` the person.
fn employer_premises() -> PremiseQuery {
    PremiseQuery::new(
        vec![
            premise(read("person/employer", "entity:", "this", "company")),
            premise(read("company/name", "text:", "company", "employer")),
        ],
        ["employer"],
    )
    .expect("premises plan")
    .this("this")
    .expect("this is bound")
}

/// A `PremiseQuery` joining two entities.
#[dialog_common::test]
async fn probe_a_premise_query_joining_two_entities() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    join_fixture(&branch, &operator, &[]).await?;
    let steps = sequence(&branch, &operator, employer_premises(), join_changes()).await?;
    report("premise query joining two entities", &steps);
    // Maintained as the rule its body is (perf/premise-query-maintained).
    // Unlike the rule's, this cover holds the person side alone, so that
    // commit is maintained rather than skipped, and moves no row.
    assert_eq!(
        took(&steps),
        [
            Recomputed, Skipped, Maintained, Maintained, Maintained, Maintained
        ]
    );
    Ok(())
}

/// `view/open` of a person employed by a company not closed: a negated
/// premise about another entity.
#[dialog_common::test]
async fn probe_a_rule_with_a_negated_premise() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let rule = compile(json!({
        "deduce": { "with": { "employer": { "the": "view/open-employer", "as": "entity:" } } },
        "when": [read("person/employer", "entity:", "this", "employer")],
        "unless": [{
            "assert": { "with": { "closed": { "the": "company/closed", "as": "boolean:" } } },
            "where": { "this": var("employer") }
        }]
    }));
    join_fixture(&branch, &operator, &[rule]).await?;
    let (bob, acme, initech) = (entity("id:bob"), entity("id:acme"), entity("id:initech"));
    let open = descriptor(json!({ "employer": { "the": "view/open-employer", "as": "entity:" } }));
    let steps = sequence(
        &branch,
        &operator,
        applied(&open, &[("this", "this"), ("employer", "employer")]),
        vec![
            (
                "add a row",
                vec![fact(
                    "person/employer",
                    &bob,
                    Value::Entity(initech.clone()),
                )],
                vec![],
            ),
            (
                "the negated fact arrives",
                vec![fact("company/closed", &acme, Value::Boolean(true))],
                vec![],
            ),
            (
                "the negated fact goes",
                vec![],
                vec![fact("company/closed", &acme, Value::Boolean(true))],
            ),
            (
                "retract the last derivation",
                vec![],
                vec![fact("person/employer", &bob, Value::Entity(initech))],
            ),
        ],
    )
    .await?;
    report("rule with a negated premise", &steps);
    assert_eq!(
        took(&steps),
        [
            Recomputed, Skipped, Maintained, Maintained, Maintained, Maintained
        ]
    );
    Ok(())
}

/// `dept/headcount` of a department: a rule with a `reduce`. A
/// deductive rule admits no fold, so the shape has no subscription to
/// probe: the rule is refused when it is compiled.
#[dialog_common::test]
fn probe_a_rule_with_a_reduce() -> anyhow::Result<()> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "count": { "the": "dept/headcount", "as": "natural:" } } },
        "when": [read("person/dept", "entity:", "member", "this")],
        "reduce": { "count": { "apply": "count", "of": var("member") } }
    }))?;
    let compiled = descriptor.compile();
    assert!(
        matches!(
            compiled,
            Err(dialog_query::TypeError::ReduceInOpenRule { .. })
        ),
        "{compiled:?}"
    );
    Ok(())
}

/// `kin/ancestor`, the transitive closure of `kin/parent`: a recursive
/// rule. Its maintained polls are counted as maintenances whether the
/// retained fixpoint was continued or rebuilt, so the rows its scans
/// read are reported beside them.
#[dialog_common::test]
async fn probe_a_recursive_rule() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let with = json!({
        "ancestor": { "the": "kin/ancestor", "as": "entity:", "cardinality": "many" }
    });
    let reach = descriptor(with.clone());
    let base = compile(json!({
        "deduce": { "with": with },
        "when": [read("kin/parent", "entity:", "this", "ancestor")]
    }));
    let step = compile(json!({
        "deduce": { "with": with },
        "when": [
            read("kin/parent", "entity:", "this", "parent"),
            { "assert": { "with": with }, "where": { "this": var("parent"), "ancestor": var("ancestor") } }
        ]
    }));
    let people: Vec<Entity> = (0..42)
        .map(|index| entity(&format!("id:p{index}")))
        .collect();
    let mut chain = Vec::new();
    for pair in people[..40].windows(2) {
        chain.push(fact("kin/parent", &pair[0], Value::Entity(pair[1].clone())));
    }
    commit(&branch, &operator, &[base, step], chain, vec![]).await?;
    let steps = sequence(
        &branch,
        &operator,
        applied(&reach, &[("this", "this"), ("ancestor", "ancestor")]),
        vec![
            (
                "add an edge",
                vec![fact(
                    "kin/parent",
                    &people[39],
                    Value::Entity(people[40].clone()),
                )],
                vec![],
            ),
            (
                "retract an edge near the end",
                vec![],
                vec![fact(
                    "kin/parent",
                    &people[38],
                    Value::Entity(people[39].clone()),
                )],
            ),
        ],
    )
    .await?;
    report("recursive rule", &steps);
    assert_eq!(took(&steps), [Recomputed, Skipped, Maintained, Maintained]);
    let (first, addition, retraction) = (
        steps[0].1.rows_read,
        steps[2].1.rows_read,
        steps[3].1.rows_read,
    );
    assert!(
        addition * 4 < first && retraction * 4 < first,
        "the fixpoint was continued, not rebuilt: {addition} and {retraction} rows read, \
         {first} on the first poll"
    );
    Ok(())
}

/// The same closure with a rule whose body reads `kin/parent` twice (a
/// grandparent is an ancestor). A deleted edge then matches two base
/// premises of one rule, which the retained fixpoint's retraction
/// declines (`fixpoint::retract`), and the fixpoint is built again from
/// nothing. The poll still counts as a maintenance: only the rows its
/// scans read show the rebuild.
#[dialog_common::test]
async fn probe_a_recursive_rule_whose_retraction_rebuilds() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let with = json!({
        "ancestor": { "the": "kin/ancestor", "as": "entity:", "cardinality": "many" }
    });
    let reach = descriptor(with.clone());
    let base = compile(json!({
        "deduce": { "with": with },
        "when": [read("kin/parent", "entity:", "this", "ancestor")]
    }));
    let grand = compile(json!({
        "deduce": { "with": with },
        "when": [
            read("kin/parent", "entity:", "this", "parent"),
            read("kin/parent", "entity:", "parent", "ancestor")
        ]
    }));
    let step = compile(json!({
        "deduce": { "with": with },
        "when": [
            read("kin/parent", "entity:", "this", "parent"),
            { "assert": { "with": with }, "where": { "this": var("parent"), "ancestor": var("ancestor") } }
        ]
    }));
    let people: Vec<Entity> = (0..42)
        .map(|index| entity(&format!("id:p{index}")))
        .collect();
    let mut chain = Vec::new();
    for pair in people[..40].windows(2) {
        chain.push(fact("kin/parent", &pair[0], Value::Entity(pair[1].clone())));
    }
    commit(&branch, &operator, &[base, grand, step], chain, vec![]).await?;
    let steps = sequence(
        &branch,
        &operator,
        applied(&reach, &[("this", "this"), ("ancestor", "ancestor")]),
        vec![
            (
                "add an edge",
                vec![fact(
                    "kin/parent",
                    &people[39],
                    Value::Entity(people[40].clone()),
                )],
                vec![],
            ),
            (
                "retract an edge near the end",
                vec![],
                vec![fact(
                    "kin/parent",
                    &people[38],
                    Value::Entity(people[39].clone()),
                )],
            ),
        ],
    )
    .await?;
    report("recursive rule whose retraction rebuilds", &steps);
    assert_eq!(took(&steps), [Recomputed, Skipped, Maintained, Maintained]);
    let first = steps[0].1.rows_read;
    let retraction = steps[3].1.rows_read;
    assert!(
        retraction >= first / 2,
        "the retraction rebuilt the fixpoint: {retraction} rows read, {first} on the first poll"
    );
    Ok(())
}

/// `view/ancestor-name`: the name of each ancestor, a plain rule reading
/// the recursive `kin/ancestor`. The subscribed concept is not
/// recursive, so the retained fixpoint does not apply, and the discovery
/// of affected entities declines any rule set it reaches recursion in.
#[dialog_common::test]
async fn probe_a_rule_reading_a_recursive_concept() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let with = json!({
        "ancestor": { "the": "kin/ancestor", "as": "entity:", "cardinality": "many" }
    });
    let base = compile(json!({
        "deduce": { "with": with },
        "when": [read("kin/parent", "entity:", "this", "ancestor")]
    }));
    let step = compile(json!({
        "deduce": { "with": with },
        "when": [
            read("kin/parent", "entity:", "this", "parent"),
            { "assert": { "with": with }, "where": { "this": var("parent"), "ancestor": var("ancestor") } }
        ]
    }));
    let named = compile(json!({
        "deduce": { "with": { "name": { "the": "view/ancestor-name", "as": "text:", "cardinality": "many" } } },
        "when": [
            { "assert": { "with": with }, "where": { "this": var("this"), "ancestor": var("ancestor") } },
            read("person/name", "text:", "ancestor", "name")
        ]
    }));
    let people: Vec<Entity> = (0..6)
        .map(|index| entity(&format!("id:p{index}")))
        .collect();
    let mut facts = Vec::new();
    for pair in people[..4].windows(2) {
        facts.push(fact("kin/parent", &pair[0], Value::Entity(pair[1].clone())));
    }
    for (index, person) in people[..4].iter().enumerate() {
        facts.push(fact("person/name", person, text(&format!("P{index}"))));
    }
    commit(&branch, &operator, &[base, step, named], facts, vec![]).await?;
    let names = descriptor(json!({
        "name": { "the": "view/ancestor-name", "as": "text:", "cardinality": "many" }
    }));
    let steps = sequence(
        &branch,
        &operator,
        applied(&names, &[("this", "this"), ("name", "name")]),
        vec![
            (
                "rename an ancestor",
                vec![fact("person/name", &people[3], text("Q3"))],
                vec![fact("person/name", &people[3], text("P3"))],
            ),
            (
                "add an edge",
                vec![
                    fact("kin/parent", &people[3], Value::Entity(people[4].clone())),
                    fact("person/name", &people[4], text("P4")),
                ],
                vec![],
            ),
        ],
    )
    .await?;
    report("rule reading a recursive concept", &steps);
    assert_eq!(took(&steps), [Recomputed, Skipped, Recomputed, Recomputed]);
    Ok(())
}

/// `view/next-age` is a person's age plus one: a rule reading a formula.
#[dialog_common::test]
async fn probe_a_rule_reading_a_formula() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let rule = compile(json!({
        "deduce": { "with": { "next": { "the": "view/next-age", "as": "natural:" } } },
        "when": [
            read("person/age", "natural:", "this", "age"),
            { "assert": "math/sum", "where": { "of": var("age"), "with": 1, "is": var("next") } }
        ]
    }));
    let (alice, bob) = (entity("id:alice"), entity("id:bob"));
    commit(
        &branch,
        &operator,
        &[rule],
        vec![fact("person/age", &alice, Value::UnsignedInt(30))],
        vec![],
    )
    .await?;
    let next = descriptor(json!({ "next": { "the": "view/next-age", "as": "natural:" } }));
    let steps = sequence(
        &branch,
        &operator,
        applied(&next, &[("this", "this"), ("next", "next")]),
        vec![
            (
                "add a row",
                vec![fact("person/age", &bob, Value::UnsignedInt(40))],
                vec![],
            ),
            (
                "change a row",
                vec![fact("person/age", &bob, Value::UnsignedInt(41))],
                vec![fact("person/age", &bob, Value::UnsignedInt(40))],
            ),
            (
                "retract a row",
                vec![],
                vec![fact("person/age", &bob, Value::UnsignedInt(41))],
            ),
        ],
    )
    .await?;
    report("rule reading a formula", &steps);
    assert_eq!(
        took(&steps),
        [Recomputed, Skipped, Maintained, Maintained, Maintained]
    );
    Ok(())
}

/// `view/adult` of a person of age at least 18: a range comparison.
#[dialog_common::test]
async fn probe_a_rule_with_a_range_comparison() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let rule = compile(json!({
        "deduce": { "with": { "age": { "the": "view/adult-age", "as": "natural:" } } },
        "when": [
            read("person/age", "natural:", "this", "age"),
            { "assert": ">=", "where": { "of": var("age"), "with": 18 } }
        ]
    }));
    let (alice, bob) = (entity("id:alice"), entity("id:bob"));
    commit(
        &branch,
        &operator,
        &[rule],
        vec![fact("person/age", &alice, Value::UnsignedInt(30))],
        vec![],
    )
    .await?;
    let adult = descriptor(json!({ "age": { "the": "view/adult-age", "as": "natural:" } }));
    let steps = sequence(
        &branch,
        &operator,
        applied(&adult, &[("this", "this"), ("age", "age")]),
        vec![
            (
                "add a row below the bound",
                vec![fact("person/age", &bob, Value::UnsignedInt(12))],
                vec![],
            ),
            (
                "cross the bound",
                vec![fact("person/age", &bob, Value::UnsignedInt(18))],
                vec![fact("person/age", &bob, Value::UnsignedInt(12))],
            ),
            (
                "retract a row",
                vec![],
                vec![fact("person/age", &bob, Value::UnsignedInt(18))],
            ),
        ],
    )
    .await?;
    report("rule with a range comparison", &steps);
    assert_eq!(
        took(&steps),
        [Recomputed, Skipped, Maintained, Maintained, Maintained]
    );
    Ok(())
}

/// The same range asked as a premise query.
#[dialog_common::test]
async fn probe_a_premise_query_with_a_range_comparison() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (alice, bob) = (entity("id:alice"), entity("id:bob"));
    commit(
        &branch,
        &operator,
        &[],
        vec![fact("person/age", &alice, Value::UnsignedInt(30))],
        vec![],
    )
    .await?;
    let query = PremiseQuery::new(
        vec![
            premise(read("person/age", "natural:", "this", "age")),
            premise(json!({ "assert": ">=", "where": { "of": var("age"), "with": 18 } })),
        ],
        ["age"],
    )?
    .this("this")?;
    let steps = sequence(
        &branch,
        &operator,
        query,
        vec![
            (
                "add a row below the bound",
                vec![fact("person/age", &bob, Value::UnsignedInt(12))],
                vec![],
            ),
            (
                "cross the bound",
                vec![fact("person/age", &bob, Value::UnsignedInt(18))],
                vec![fact("person/age", &bob, Value::UnsignedInt(12))],
            ),
        ],
    )
    .await?;
    report("premise query with a range comparison", &steps);
    assert_eq!(took(&steps), [Recomputed, Skipped, Maintained, Maintained]);
    Ok(())
}

/// A cardinality-one read electing among the claims of a cell: two
/// claims of `task/status`, the newer read; retracting it uncovers the
/// older one.
#[dialog_common::test]
async fn probe_a_cardinality_one_read_with_a_ranking() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let task = entity("id:task");
    commit(
        &branch,
        &operator,
        &[],
        vec![fact("task/status", &task, text("open"))],
        vec![],
    )
    .await?;
    let status = descriptor(json!({ "status": { "the": "task/status", "as": "text:" } }));
    let steps = sequence(
        &branch,
        &operator,
        applied(&status, &[("this", "this"), ("status", "status")]),
        vec![
            (
                "a newer claim outranks",
                vec![fact("task/status", &task, text("done"))],
                vec![],
            ),
            (
                "the winner is retracted",
                vec![],
                vec![fact("task/status", &task, text("done"))],
            ),
        ],
    )
    .await?;
    report("cardinality-one read with a ranking", &steps);
    assert_eq!(took(&steps), [Recomputed, Skipped, Maintained, Maintained]);
    Ok(())
}

/// Each to-do with a title, and how many tags it has.
fn counted() -> Fold<AttributeQuery, AttributeQuery> {
    let read = |the: Term<Relation>, is: &str| {
        AttributeQuery::new(
            the,
            Term::<Entity>::var("t"),
            Term::<Any>::var(is),
            Term::blank(),
            None,
        )
    };
    Fold::new(
        read(Term::from(dialog_query::the!("todo/title")), "title"),
        read(Term::from(dialog_query::the!("todo/tag")), "g"),
        Reduce::new(
            vec!["t".into()],
            vec![ReduceEntry::new("tags", Aggregator::Count, Term::var("g"))],
        ),
    )
}

fn todo_changes() -> Vec<(
    &'static str,
    Vec<AttributeStatement>,
    Vec<AttributeStatement>,
)> {
    let two = entity("id:todo-2");
    vec![
        (
            "add a tag",
            vec![fact("todo/tag", &two, text("home"))],
            vec![],
        ),
        (
            "retract the last tag",
            vec![],
            vec![fact("todo/tag", &two, text("home"))],
        ),
    ]
}

async fn todo_fixture(branch: &Branch, operator: &Operator) -> anyhow::Result<()> {
    let (one, two) = (entity("id:todo-1"), entity("id:todo-2"));
    commit(
        branch,
        operator,
        &[],
        vec![
            fact("todo/title", &one, text("One")),
            fact("todo/tag", &one, text("work")),
            fact("todo/title", &two, text("Two")),
        ],
        vec![],
    )
    .await
}

/// A fold subscribed as a plain query, and as a standing fold.
#[dialog_common::test]
async fn probe_a_fold() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    todo_fixture(&branch, &operator).await?;
    let steps = sequence(&branch, &operator, counted(), todo_changes()).await?;
    report("fold as a plain subscription", &steps);
    assert_eq!(took(&steps), [Recomputed, Skipped, Recomputed, Recomputed]);

    let mut standing = branch.subscribe_fold(counted());
    standing.poll(&operator).await?.expect("the first poll");
    let (recomputes, refolds) = (standing.recomputes(), standing.refolds());
    assert_eq!(
        (recomputes, refolds),
        (2, 2),
        "both inner queries, both groups"
    );
    for (label, asserted, retracted) in todo_changes() {
        commit(&branch, &operator, &[], asserted, retracted).await?;
        standing.poll(&operator).await?.expect("a moved group");
        println!(
            "PROBE standing fold | {label} | recomputes {} | refolds {}",
            standing.recomputes(),
            standing.refolds()
        );
    }
    assert_eq!(standing.recomputes(), 2, "no inner query asked again whole");
    assert_eq!(standing.refolds(), 4, "one group folded again per change");
    Ok(())
}

/// A fold whose inputs are a fold: each project with the sum of its
/// to-dos' tag counts.
#[dialog_common::test]
async fn probe_a_nested_fold() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let filed = descriptor(json!({ "project": { "the": "todo/project", "as": "entity:" } }));
    let tagged = descriptor(json!({
        "project": { "the": "todo/project", "as": "entity:" },
        "tag": { "the": "todo/tag", "as": "text:", "cardinality": "many" }
    }));
    let named = descriptor(json!({ "name": { "the": "project/name", "as": "text:" } }));
    let inner = Fold::new(
        applied(&filed, &[("this", "t"), ("project", "p")]),
        applied(&tagged, &[("this", "t"), ("project", "p"), ("tag", "g")]),
        Reduce::new(
            vec!["t".into(), "p".into()],
            vec![ReduceEntry::new("tags", Aggregator::Count, Term::var("g"))],
        ),
    );
    let outer = Fold::new(
        applied(&named, &[("this", "p"), ("name", "name")]),
        inner,
        Reduce::new(
            vec!["p".into()],
            vec![ReduceEntry::new(
                "total",
                Aggregator::Sum,
                Term::var("tags"),
            )],
        ),
    );
    let (project, one, two) = (
        entity("id:project"),
        entity("id:todo-1"),
        entity("id:todo-2"),
    );
    commit(
        &branch,
        &operator,
        &[],
        vec![
            fact("project/name", &project, text("Home")),
            fact("todo/project", &one, Value::Entity(project.clone())),
            fact("todo/tag", &one, text("work")),
            fact("todo/project", &two, Value::Entity(project.clone())),
        ],
        vec![],
    )
    .await?;
    let mut standing = branch.subscribe_fold(outer);
    standing.poll(&operator).await?.expect("the first poll");
    let first = standing.recomputes();
    println!("PROBE nested fold | first poll | recomputes {first}");
    let mut recomputes = vec![];
    for (label, asserted, retracted) in todo_changes() {
        commit(&branch, &operator, &[], asserted, retracted).await?;
        standing.poll(&operator).await?.expect("a moved group");
        println!(
            "PROBE nested fold | {label} | recomputes {} | inner fold recomputes {}",
            standing.recomputes(),
            standing.inputs().recomputes()
        );
        recomputes.push(standing.inputs().recomputes());
    }
    assert_eq!(
        recomputes,
        [2, 3],
        "the inner fold, a plain subscription, is asked again whole on each change"
    );
    Ok(())
}

/// Rules in a stack's `session:` layer, over facts in the primary and in
/// `session:` itself.
#[dialog_common::test]
async fn probe_rules_in_the_session_layer() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    join_fixture(&branch, &operator, &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    stack
        .transaction()
        .assert(employer_rule().at(session_layer()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let query = employer_query();
    let mut subscription = stack.subscription(query.clone()).counting();
    let mut steps = Vec::new();
    let now = fresh_in(&stack, &operator, &query).await?;
    steps.push((
        "first poll",
        polled(&mut subscription, &operator, now).await?,
    ));
    let (bob, carol, acme) = (entity("id:bob"), entity("id:carol"), entity("id:acme"));
    for (label, statements, retracted, in_session) in [
        (
            "a primary commit outside the cover",
            vec![fact("unread/noise", &entity("id:noise"), text("noise"))],
            vec![],
            false,
        ),
        (
            "a primary commit adds a row",
            vec![fact("person/employer", &bob, Value::Entity(acme.clone()))],
            vec![],
            false,
        ),
        (
            "a session write adds a row",
            vec![fact("person/employer", &carol, Value::Entity(acme.clone()))],
            vec![],
            true,
        ),
        (
            "a session write renames the joined company",
            vec![fact("company/name", &acme, text("Acme Corp"))],
            vec![],
            true,
        ),
        (
            "a session retraction removes the last derivation",
            vec![],
            vec![fact("person/employer", &carol, Value::Entity(acme.clone()))],
            true,
        ),
    ] {
        let mut transaction = stack.transaction();
        for statement in statements {
            transaction = if in_session {
                transaction.assert(statement.at(session_layer()))
            } else {
                transaction.assert(statement)
            };
        }
        for statement in retracted {
            transaction = transaction.retract(statement.at(session_layer()));
        }
        transaction.commit().publish().perform(&operator).await?;
        branch.refresh(&operator).await?;
        let now = fresh_in(&stack, &operator, &query).await?;
        steps.push((label, polled(&mut subscription, &operator, now).await?));
    }
    report("rules in the session layer", &steps);
    assert_eq!(
        took(&steps),
        [
            Recomputed, Skipped, Maintained, Maintained, Maintained, Maintained
        ]
    );
    Ok(())
}
