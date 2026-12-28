//! A replica that holds none of the tree reads what the rules report in a
//! number of round trips that neither the layers nor the rules add to: the
//! layers are read together, and so is what each rule, source map and
//! revocation is judged by. Each report answers what the replica that wrote
//! the rules reads.

use anyhow::Result;
use dialog_corpus::{
    Cardinality, Change, Changes, Entity, Relation, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::Seed;
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::declaration::revoked_attr;
use dialog_query::query::{PremiseQuery, PremiseRow};
use dialog_query::rule::canonical::Label;
use dialog_query::rule::statement::source_attr;
use dialog_query::{AttributeQuery, DeductiveRule, InductiveRule, Premise, Proposition, Term};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::{Env, REPLICA, replica_in};
use super::syntax_rule_tests::expands;
use crate::helpers::{Order, arrive};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::rules::operator_attr;
use crate::{Branch, LayerDeclaration, LayerType};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The round trips a cold read of a report takes at most, whatever the
/// layers and the rules. One layer and one rule after another, they are 15
/// to 68 over eight layers.
const TRIPS: usize = 4;

/// Each report, and how many rows it has of a [`group`] of rules.
const REPORTS: [(&str, usize); 5] = [
    ("dialog.rule/error", 6),
    ("dialog.rule/invalid", 3),
    ("dialog.rule/quarantined", 1),
    ("dialog.rule/dormant", 1),
    ("dialog.source/invalid", 2),
];

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, value: Json) -> Json {
    json!({
        "assert": { "with": { "v": { "the": the, "as": "text:" } } },
        "where": { "this": var("this"), "v": value }
    })
}

/// `to` deduced from `from`, but where `unless` holds.
fn deduce(to: &str, from: &str, unless: Option<&str>) -> Result<DeductiveRule> {
    let mut rule = json!({
        "deduce": { "with": { "v": { "the": to, "as": "text:" } } },
        "when": [read(from, var("v"))]
    });
    if let Some(unless) = unless {
        rule["unless"] = json!([read(unless, json!("x"))]);
    }
    Ok(serde_json::from_value(rule)?)
}

/// The rules numbered `at` of `layer`, as a peer may have written them: one
/// that is sound, two that close a cycle through an absence, one whose need
/// no rule derives and one the index does not list as reading what it needs,
/// one refused for the layer variable its source map names, bound to a text, a body that is
/// no rule, two source maps that do not read, an effect on a relation that
/// [`revoked`] puts to sleep, and two rules about syntax, of which the index
/// lists the second under another operator than its own.
fn group(layer: usize, at: usize, changes: &mut Changes) -> Result<()> {
    let name = |relation: &str| format!("r{at}.l{layer}/{relation}");
    deduce(&name("sound"), &name("base"), None)?.assert(changes);
    deduce(&name("p"), &name("base"), Some(&name("q")))?.assert(changes);
    deduce(&name("q"), &name("p"), None)?.assert(changes);
    deduce(&name("needing"), &name("absent"), None)?
        .needing(vec![name("absent")])?
        .assert(changes);

    let mut unlisted = Changes::new();
    deduce(&name("unlisted"), &name("sound"), None)?
        .needing(vec![name("sound")])?
        .assert(&mut unlisted);
    for (of, the, change) in unlisted.iter() {
        if let Change::Assert(is, cardinality) = change
            && the.to_string() != "dialog.rule/reads"
        {
            changes.associate(the.clone(), of.clone(), is.clone(), *cardinality);
        }
    }

    let placed: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": {
            "text": { "the": name("placed"), "as": "text:", "in": var("place") }
        } },
        "when": [read(&name("base"), var("text")), {
            "assert": { "with": { "layer": { "the": name("place"), "as": "text:" } } },
            "where": { "this": var("this"), "layer": var("place") }
        }]
    }))?;
    let subject = placed.this();
    placed.assert(changes);
    let names: Relation = "dialog.source/names".parse()?;
    for of in [subject, format!("rule:r{at}.l{layer}.alone").parse()?] {
        changes.associate(names.clone(), of, Value::UnsignedInt(7), Cardinality::Many);
    }
    changes.associate(
        source_attr(),
        format!("rule:r{at}.l{layer}.junk").parse()?,
        Value::Bytes(b"no rule".to_vec()),
        Cardinality::Many,
    );

    let effect: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "v": { "the": name("effect"), "as": "text:" } } },
        "when": [read(&name("base"), var("v"))]
    }))?;
    effect
        .labeled(Label {
            trigger: Some(name("base").into()),
        })?
        .assert(changes);

    for (operator, listed) in [("done", true), ("lost", false)] {
        let rule = expands(&name(operator), &name("made"))?;
        for (the, mut is) in rule.facts() {
            if !listed && the == operator_attr() {
                is = Value::Entity("operator:other".parse()?);
            }
            changes.associate(the, rule.entity().clone(), is, Cardinality::Many);
        }
    }
    Ok(())
}

/// The revocation of what the effect of each group fires on.
fn revoked(layers: usize, groups: usize) -> Result<Changes> {
    let mut changes = Changes::new();
    for (layer, at) in (0..=layers).flat_map(|layer| (0..groups).map(move |at| (layer, at))) {
        changes.associate(
            revoked_attr(),
            format!("the:r{at}.l{layer}").parse()?,
            Value::String(format!("r{at}.l{layer}/base")),
            Cardinality::Many,
        );
    }
    Ok(changes)
}

/// A replica that holds nothing but the head of a branch with `groups`
/// groups of rules in its primary and in each of `layers` durable layers,
/// and what the branch that wrote them reports, in the order of [`REPORTS`].
async fn replica(layers: usize, groups: usize) -> Result<(Env, Branch, Vec<Vec<String>>)> {
    let mut written = Vec::new();
    let (env, branch) = replica_in(
        &Seed::new(REPLICA),
        async |repository, upstream, operator| {
            let mut primary = revoked(layers, groups)?;
            for at in 0..groups {
                group(0, at, &mut primary)?;
            }
            for layer in 1..=layers {
                let donor = repository
                    .branch(format!("donor-{layer}"))
                    .open()
                    .perform(operator)
                    .await?;
                let mut changes = Changes::new();
                for at in 0..groups {
                    group(layer, at, &mut changes)?;
                }
                arrive(&donor, operator, changes).await?;
                donor.refresh(operator).await?;
                let held = donor.revision().expect("the donor's revision");
                let name: Entity = format!("memory:l{layer}").parse()?;
                LayerDeclaration::new(name.clone(), LayerType::Branch).assert(&mut primary);
                for (the, is) in [
                    (branch_revision_attr(), revision_entity(&held)),
                    (branch_tree_attr(), tree_value(&held.tree)),
                ] {
                    primary.associate(the, name.clone(), is, Cardinality::One);
                }
            }
            arrive(upstream, operator, primary).await?;
            upstream.refresh(operator).await?;
            let stack = upstream.stack().perform(operator).await?;
            for (the, _) in REPORTS {
                let source = stack.query();
                let rows = source.select(report_of(the)?).perform(operator);
                written.push(rows_of(rows.try_collect().await?));
            }
            Ok(())
        },
    )
    .await?;
    Ok((env, branch, written))
}

/// A read of every fact of `the`.
fn report_of(the: &str) -> Result<PremiseQuery> {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from(the.parse::<Relation>()?)),
        Term::<Entity>::var("of"),
        Term::var("is"),
        Term::blank(),
        Some(Cardinality::Many),
    );
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
        ["of", "is"],
    )?)
}

fn rows_of(rows: Vec<PremiseRow>) -> Vec<String> {
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| format!("{:?} {:?}", row.get("of"), row.get("is")))
        .collect();
    rows.sort();
    rows
}

async fn assert_reports_in_few_trips(layers: usize, groups: usize, orders: &[Order]) -> Result<()> {
    let mut wrong = Vec::new();
    for (nth, (the, each)) in REPORTS.into_iter().enumerate() {
        for order in orders {
            let (env, branch, written) = replica(layers, groups).await?;
            let stack = branch.stack().perform(&env).await?;
            env.reset();
            let source = stack.query();
            let read = source.select(report_of(the)?).perform(&env);
            let (rows, rounds) = env.rounds(*order, read.try_collect::<Vec<_>>()).await;
            let rows = rows_of(rows?);
            assert_eq!(rows, written[nth], "{the}, {layers} layers, {order:?}");
            assert_eq!(rows.len(), each * groups * (layers + 1), "{the}: {rows:?}");
            if rounds.len() > TRIPS {
                wrong.push(format!(
                    "{the}, {order:?}: {} trips, {rounds:?}",
                    rounds.len()
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{layers} layers, {groups} groups of rules:\n{}",
        wrong.join("\n")
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_the_reports_of_one_layer_in_few_trips() -> Result<()> {
    assert_reports_in_few_trips(1, 24, &Order::ALL).await
}

#[dialog_common::test]
async fn it_reads_the_reports_of_many_layers_in_as_few_trips() -> Result<()> {
    assert_reports_in_few_trips(8, 24, &[Order::Together]).await
}

#[dialog_common::test]
async fn it_reads_the_reports_of_many_rules_in_as_few_trips() -> Result<()> {
    assert_reports_in_few_trips(1, 120, &[Order::Together]).await
}
