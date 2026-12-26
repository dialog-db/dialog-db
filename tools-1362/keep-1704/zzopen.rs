#![allow(warnings)]
use dialog_query::{Environment, Planner, Premise, Proposition};
use serde_json::{json, Value as J};
fn v(n: &str) -> J { json!({"?": {"name": n}}) }
fn p(the: &str, c: &str, is: J) -> J { json!({"assert": {"the": {"symbol:": the}, "cardinality": c}, "where": {"of": v("d"), "is": is}}) }
fn main() {
    let mut note = p("doc/note", "one", v("n")); note["where"]["in"] = v("l");
    let body = [p("doc/title", "one", v("t")), p("doc/shared", "many", v("l")), note, p("doc/open", "one", json!(true))];
    let mut seen = std::collections::BTreeMap::new();
    for o in 0..256usize { let ix = [o & 3, o >> 2 & 3, o >> 4 & 3, o >> 6 & 3]; let mut s = ix.to_vec(); s.sort(); if s != [0, 1, 2, 3] { continue }
        let ps: Vec<Premise> = ix.iter().map(|i| Premise::Assert(serde_json::from_value::<Proposition>(body[*i].clone()).unwrap())).collect();
        let plan = Planner::from(ps).plan(&Environment::new()).unwrap();
        let t = plan.steps.iter().map(|s| { let t = format!("{}", s.as_premise()); let n = ["title", "shared", "note", "open"].into_iter().find(|n| t.contains(n)).unwrap(); format!("{n}:{}", s.cost()) }).collect::<Vec<_>>().join(" > ");
        *seen.entry(t).or_insert(0usize) += 1; }
    for (t, n) in seen { println!("{n:>3} orders: {t}"); }
}
