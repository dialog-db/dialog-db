//! What a rule costs to run does not depend on how it is written: not on
//! the order its premises are listed in, not on what its variables are
//! called, and not on what the concept it concludes is called (#1560,
//! #1190).

use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{Context as _, Result, anyhow, bail};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step};
use dialog_query::constraint::Constraint;
use dialog_query::rule::{DeduceDescriptor, TypeEnv};
use dialog_query::{Conjunction, Environment, Plan, Planner, Premise, Proposition};
use serde_json::{Value as Json, json};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The fixtures, the three #1190 found a rule of two costs in among them.
const DOCUMENTS: [(&str, &str); 9] = [
    ("chat", include_str!("fixtures/chat.clj")),
    ("chat-list", include_str!("fixtures/chat-list.clj")),
    ("done", include_str!("fixtures/done.clj")),
    ("grocery", include_str!("fixtures/grocery.clj")),
    ("haiku-list", include_str!("fixtures/haiku-list.clj")),
    ("haiku-todo", include_str!("fixtures/haiku-todo.clj")),
    ("layered-todo", include_str!("fixtures/layered-todo.clj")),
    ("table", include_str!("fixtures/table.clj")),
    ("todo", include_str!("fixtures/todo.clj")),
];

/// The orders of `count` premises a body is planned in: as listed, the
/// reverse, and each premise in turn moved to the front.
fn orders(count: usize) -> Vec<Vec<usize>> {
    let mut orders: Vec<Vec<usize>> = vec![(0..count).collect(), (0..count).rev().collect()];
    for front in 1..count {
        let mut order: Vec<usize> = (0..count).filter(|at| *at != front).collect();
        order.insert(0, front);
        orders.push(order);
    }
    orders
}

/// A planner of `premises`, listed in `order`.
fn listed(premises: &[Premise], order: &[usize], types: &Arc<TypeEnv>) -> Planner {
    let premises: Vec<Premise> = order.iter().map(|at| premises[*at].clone()).collect();
    Planner::with_types(premises, types.clone())
}

/// The premises of `plan` in the order they run, and what each costs.
fn steps(plan: &Conjunction) -> Vec<(String, usize)> {
    plan.steps
        .iter()
        .map(|step| (format!("{:?}", step.as_premise()), step.cost()))
        .collect()
}

/// Every rule body of the fixtures has one plan, whole, in whatever order
/// its premises are listed, read for every subject and for one.
#[dialog_common::test]
fn it_plans_a_rule_alike_in_every_order_of_its_premises() -> Result<()> {
    let base = Analyzer::new()?.with_policies(dialog_html::policies());
    let mut planned = BTreeSet::new();
    for (name, text) in DOCUMENTS {
        for step in check(&base, text).steps() {
            let analysis = match step {
                Step::Deduce(rule) => rule.analysis(),
                Step::Induce(rule) => rule.analysis(),
                Step::Query(query) => match &query.rule {
                    Some(rule) => rule.analysis(),
                    None => continue,
                },
                _ => continue,
            };
            let premises = &analysis.premises;
            for bound in [&[][..], &["this"]] {
                let mut scope = Environment::new();
                for name in bound {
                    scope.add(*name);
                }
                let mut first = None;
                for order in orders(premises.len()) {
                    let plan = listed(premises, &order, &analysis.types)
                        .plan(&scope)
                        .map_err(|error| anyhow!("{name}: {error}"))?;
                    let found = steps(&plan);
                    let first = first.get_or_insert_with(|| found.clone());
                    assert_eq!(&found, first, "{name}, {bound:?} bound, listed {order:?}");
                }
            }
            if premises.len() > 1 {
                planned.insert(name);
            }
        }
    }
    for name in ["chat", "haiku-todo", "layered-todo"] {
        assert!(planned.contains(name), "{name} has a rule of some premises");
    }
    Ok(())
}

/// Every order of `count` premises.
fn every_order(count: usize) -> Vec<Vec<usize>> {
    (0..count).fold(vec![Vec::new()], |orders, last| {
        let mut longer = Vec::new();
        for order in orders {
            for at in 0..=order.len() {
                let mut order: Vec<usize> = order.clone();
                order.insert(at, last);
                longer.push(order);
            }
        }
        longer
    })
}

/// What a step reads or parts by, and nothing of what its variables are
/// called: the relation of a read, the pattern of a partition.
fn read_by(premise: &Premise) -> Option<String> {
    match premise {
        Premise::Assert(Proposition::Attribute(query)) => Some(format!("{:?}", query.the())),
        Premise::Assert(Proposition::Constraint(Constraint::Partition(partition))) => {
            Some(format!("{:?}", partition.by()))
        }
        _ => None,
    }
}

/// A rule the engine is given that parts the forms of a syntax by patterns has one plan, in
/// every order of its premises and whatever its variables are called. Two of
/// the partitions here part the same forms and cost the same, so it is by
/// their patterns that one runs before the other. Each runs as soon as what
/// it parts is bound: it reads nothing and gives a row for one.
#[dialog_common::test]
fn it_plans_partitions_of_syntax_alike_however_written() -> Result<()> {
    let names = [
        [
            "m", "forms", "asserts", "rest", "retracts", "others", "note",
        ],
        ["a", "b", "c", "d", "e", "f", "g"],
        ["g", "f", "e", "d", "c", "b", "a"],
        ["z", "a", "y", "b", "x", "c", "w"],
        // The variable a pattern writes twice is kept as `0`.
        ["2", "1", "0", "4", "3", "6", "5"],
    ];
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, cardinality: &str, of: &str, is: &str| {
        json!({ "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
                "where": { "of": var(of), "is": var(is) } })
    };
    let part = |of: &str, by: Json, matched: Json, rest: &str| {
        json!({ "assert": "collection/partition",
                "where": { "of": var(of), "by": { "match": { "tuple": by } },
                           "match": matched, "rest": var(rest) } })
    };
    let mut first = None;
    for [m, forms, asserts, rest, retracts, others, note] in names {
        let write = |the: &str, is: &str| json!({ "attribute": { "the": the }, "of": var(m), "is": var(is) });
        let descriptor: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [
                write("app.s/asserts", asserts),
                write("app.s/retracts", retracts),
                write("app.s/others", others),
            ],
            "when": [
                read("app.s/forms", "one", m, forms),
                part(forms, json!([{ "text:": "assert" }, { "?": {} }]), var(asserts), rest),
                part(
                    rest,
                    json!([{ "text:": "retract" }, { "tuple": [var("same"), var("same")] }]),
                    var(retracts),
                    others,
                ),
                part(forms, json!([{ "text:": "retract" }, { "?": {} }]), json!({ "?": {} }), note),
                read("app.s/note", "many", m, note),
            ],
        }))?;
        let rule = descriptor.compile_unstored()?;
        let analysis = rule.analysis();
        let mut whole = None;
        for order in every_order(analysis.premises.len()) {
            let plan =
                listed(&analysis.premises, &order, &analysis.types).plan(&Environment::new())?;
            let found = steps(&plan);
            let whole = whole.get_or_insert_with(|| found.clone());
            assert_eq!(&found, whole, "{m}, listed {order:?}");

            let premises: Vec<Premise> = plan.steps.iter().map(Plan::as_premise).collect();
            let costs = plan.steps.iter().map(Plan::cost);
            let read: Vec<_> = premises.iter().map(read_by).zip(costs).collect();
            let first = first.get_or_insert_with(|| read.clone());
            assert_eq!(&read, first, "{m}, listed {order:?}");

            let parts = |premise: &Premise| {
                matches!(
                    premise,
                    Premise::Assert(Proposition::Constraint(Constraint::Partition(_)))
                )
            };
            let parted = premises.iter().map(parts).collect::<Vec<_>>();
            assert!(
                parted.starts_with(&[false, true, true, true]),
                "{premises:?}"
            );
        }
    }
    Ok(())
}

/// The name of the concept a rule elects into and the names of its
/// variables cost its reader nothing. The name went into what the election
/// stores its record under, and the planner took one of two reads that cost
/// the same by it: a rule read back from storage lists its premises by
/// their encoded names, and under one name in two or three it read every
/// record for each subject.
#[dialog_common::test]
fn it_plans_an_election_alike_whatever_it_is_called() -> Result<()> {
    let names = [
        "a", "b", "c", "d", "e", "f", "most", "top", "best", "peak", "newest", "z",
    ];
    for (fold, from) in [("max", ""), ("min", ""), ("max", " :in ?layer")] {
        let mut first = None;
        for name in names {
            for (subject, value) in [("x", "v"), ("a", "z"), ("z", "a")] {
                let concept = format!(
                    "(concept :k/m :the mx.k/m :as integer) \
                     (concept :k/{name} :the mx.k/{name} :as {{:v integer}}) \
                     (rule (deduce (?{subject} :k/{name} {{:v ({fold} ?{value})}})) \
                     (?{subject} :k/m* ?{value}{from}))"
                );
                let checked = check(&Analyzer::new()?, &concept);
                if let Some(refused) = checked.refusals().next() {
                    bail!("{concept}: {}", refused.message);
                }
                let mut found = Vec::new();
                for step in checked.steps() {
                    let Step::Deduce(rule) = step else {
                        continue;
                    };
                    let analysis = rule.analysis();
                    let mut costs = BTreeSet::new();
                    for order in orders(analysis.premises.len()) {
                        let plan = listed(&analysis.premises, &order, &analysis.types)
                            .plan(&Environment::new())?;
                        costs.insert(plan.steps.iter().map(Plan::cost).collect::<Vec<_>>());
                    }
                    assert_eq!(costs.len(), 1, "{concept}: {costs:?}");
                    found.extend(costs);
                }
                assert_eq!(found.len(), 1, "a pick is one rule");
                let first = first.get_or_insert_with(|| found.clone());
                assert_eq!(&found, first, "{concept}");
            }
        }
    }
    Ok(())
}

/// What the rule below reads where `x:1` holds `firsts` things by the first
/// relation and `seconds` by the second, each with a thing of its own by the
/// third or the fourth, and one of each meet. `names` are the relations'.
async fn rows_joined(names: &[&str; 4], firsts: usize, seconds: usize) -> Result<usize> {
    let [first, second, third, fourth] = names;
    let mut book = Notebook::open().await?;
    let mut facts = String::from("(concept :k/n :the x.k/n :as natural) (assert (x:1 :k/n* 1))\n");
    for name in names {
        facts += &format!("(concept :f/{name} :the x.f/{name} :as entity)\n");
    }
    for at in 0..firsts {
        facts +=
            &format!("(assert (x:1 :f/{first}* a:{at})) (assert (a:{at} :f/{third}* c:{at}))\n");
    }
    for at in 0..seconds {
        let met = if at == 0 { 0 } else { firsts + at };
        facts +=
            &format!("(assert (x:1 :f/{second}* b:{at})) (assert (b:{at} :f/{fourth}* c:{met}))\n");
    }
    book.submit(&facts).await?;
    book.submit(&format!(
        "(rule (deduce (?x :k/n* ?m)) (?x :k/n* ?n) (?n < 3) ({{:of ?n :with 1}} math-sum ?m)
           (?x :f/{first}* ?p) (?x :f/{second}* ?q) (?p :f/{third}* ?c) (?q :f/{fourth}* ?c))"
    ))
    .await?;
    let query = book.select("(select (?x :k/n* ?v))")?;
    let mut read = book.branch.subscribe(query.select.clone()).counting();
    read.poll(&book.operator).await?;
    assert_eq!(read.results().iter().count(), 3, "{names:?}");
    read.rows_read().context("a counting subscription counts")
}

/// A rule that goes from one thing by two relations of many values, and on
/// from what each finds to where they meet, reads what each holds, whatever
/// the relations are called. Under some names it read every pair of the two
/// (#1482, #1190).
#[dialog_common::test]
async fn it_joins_two_paths_alike_whatever_they_are_called() -> Result<()> {
    const EACH: usize = 40;
    // The rule runs once for each of the numbers 1, 2 and 3, and a round
    // reads by the four relations.
    const MOST: usize = 3 * 4 * EACH;
    let letters = ["a", "b", "y", "z"];
    for one in letters {
        for two in letters {
            for three in letters {
                for four in letters {
                    let names = [one, two, three, four];
                    if names.iter().collect::<BTreeSet<_>>().len() < names.len() {
                        continue;
                    }
                    let read = rows_joined(&names, EACH, EACH).await?;
                    assert!(read <= MOST, "{names:?} read {read} rows");
                }
            }
        }
    }
    Ok(())
}
