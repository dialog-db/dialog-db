//! What a rule costs to run does not depend on how it is written: not on
//! the order its premises are listed in, not on what its variables are
//! called, and not on what the concept it concludes is called (#1560,
//! #1190).

use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{Result, anyhow, bail};
use dialog_notation::{Analyzer, Step, check};
use dialog_query::rule::TypeEnv;
use dialog_query::{Conjunction, Environment, Plan, Planner, Premise};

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
                    "(claim (:k/m* integer) :mx.k/m) \
                     (concept (?{subject} :k/{name} {{:v ({fold} ?{value})}}) \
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
                assert_eq!(found.len(), 2, "an election is two rules");
                let first = first.get_or_insert_with(|| found.clone());
                assert_eq!(&found, first, "{concept}");
            }
        }
    }
    Ok(())
}
