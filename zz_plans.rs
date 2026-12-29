//! Review of #2465: the plan of each rule body given (hex, one a line), with
//! nothing bound and with the entity bound. One line a scope: the body's first
//! 24 hex digits of its hash, scope, cost, and each step with its cost.
use std::io::BufRead as _;
use dialog_query::{DeductiveRule, Environment};
use dialog_query::rule::inductive::InductiveRule;
fn main() {
    for (at, line) in std::io::stdin().lock().lines().enumerate() {
        let line = line.unwrap();
        let body: Vec<u8> = (0..line.len() / 2).map(|at| u8::from_str_radix(&line[2 * at..2 * at + 2], 16).unwrap()).collect();
        let (deductive, inductive) = (DeductiveRule::decode(&body), InductiveRule::decode(&body));
        if deductive.is_err() && inductive.is_err() { println!("{at}\tunread"); continue }
        for bound in [false, true] {
            let mut scope = Environment::new();
            if bound { scope.add("this"); }
            let plan = match (&deductive, &inductive) { (Ok(rule), _) => rule.plan(&scope), (_, Ok(rule)) => rule.plan(&scope), _ => unreachable!() };
            let steps: Vec<String> = plan.steps.iter().map(|step| format!("[{}] {}", step.cost(), step.as_premise())).collect();
            println!("{at}\t{bound}\t{}\t{}", plan.cost, steps.join(" ;; ").replace(['\n', '\t'], " "));
        }
    }
}
