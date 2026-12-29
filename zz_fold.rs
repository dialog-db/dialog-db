//! Review of #2404: the relation a fold concludes is named by its rule
//! (`notation::fold::name`), and a branch refuses a fold under another name.
//!   /home/user/target-pr/release/zz_fold            names of folds in many writings
//!   /home/user/target-pr/release/zz_fold write      bodies of symmetrical folds, named here
//!   /home/user/target-pr/release/zz_fold misnamed         folds that read back misnamed, written as JSON
//!   /home/user/target-pr/release/zz_fold read < it  whether each is taken here
use std::collections::BTreeSet;
use std::io::BufRead as _;

use dialog_query::DeductiveRule;
use dialog_query::notation::fold;
use dialog_query::rule::DeduceDescriptor;
use serde_json::{Value, json};

fn var(name: &str) -> Value {
    json!({"?": {"name": name}})
}
fn typed(name: &str) -> Value {
    json!({"?": {"name": name, "type": {"type": {"entity": {}}}}})
}
fn read(the: &str, of: Value, is: Value) -> Value {
    json!({"assert": {"the": {"symbol:": the}, "cardinality": "many"}, "where": {"of": of, "is": is}})
}
fn written(the: &str, when: &[Value]) -> Value {
    json!({"deduce": [{"attribute": {"the": the, "cardinality": "one"},
        "of": var("this"), "is": var("v"), "fold": {"apply": "count"}}], "when": when})
}
fn made(the: &str, when: &[Value]) -> DeductiveRule {
    serde_json::from_value::<DeduceDescriptor>(written(the, when)).unwrap().compile().unwrap()
}
/// The fold of `when` under its own name.
fn own(when: &[Value]) -> DeductiveRule {
    made(&fold::name(&made("dialog.n.f.a/count", when)).unwrap(), when)
}
fn orders(count: usize) -> Vec<Vec<usize>> {
    (0..count).fold(vec![vec![]], |all: Vec<Vec<usize>>, at| {
        all.iter().flat_map(|it| (0..=it.len()).map(move |place| {
            let mut it = it.clone();
            it.insert(place, at);
            it
        })).collect()
    })
}

/// Two pairs, each two sides of an equality one of which is typed; `numbers`
/// of the two pairs.
fn pairs(name: usize, called: &[usize], numbers: [Value; 2]) -> Vec<Value> {
    let called: Vec<&str> = called.iter().map(|at| ["a", "b", "c", "d"][*at]).collect();
    let mut when = vec![read("log/v", var("this"), var("v"))];
    for (one, other) in [(0, 2), (2, 0), (1, 3), (3, 1)] {
        when.push(read(&format!("log/to{name}"), var(called[one]), var(called[other])));
    }
    for at in 0..4 {
        when.push(read("log/n", var(called[at]), numbers[at / 2].clone()));
    }
    for (one, other) in [(0, 1), (2, 3)] {
        when.push(json!({"assert": "==", "where": {"this": typed(called[one]), "is": var(called[other])}}));
    }
    when
}

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("write") => {
            // Folds of a ring, of 3 to 12 variables, of one relation.
            for size in 2..13 {
                let when: Vec<Value> = [read("log/v", var("this"), var("v"))].into_iter()
                    .chain((0..size).map(|at| read("log/to", var(&format!("a{at}")), var(&format!("a{}", (at + 1) % size))))).collect();
                let rule = own(&when);
                let hex: String = rule.encode().iter().map(|it| format!("{it:02x}")).collect();
                println!("ring{size} {hex}");
            }
        }
        Some("read") => {
            for line in std::io::stdin().lock().lines() {
                let line = line.unwrap();
                let (what, hex) = line.split_once(' ').unwrap();
                let body: Vec<u8> = (0..hex.len() / 2).map(|at| u8::from_str_radix(&hex[2 * at..2 * at + 2], 16).unwrap()).collect();
                let rule = DeductiveRule::decode(&body).unwrap();
                println!("{what}: its name is its own here: {}", fold::names(&rule));
            }
        }
        Some("misnamed") => {
            // The writings of the first folds that read back under a name not
            // their own, one a fold, for `h-repo`.
            for name in 0..40 {
                for called in orders(4) {
                    let when = pairs(name, &called, [json!(1), json!(1.0)]);
                    let rule = own(&when);
                    if !fold::names(&DeductiveRule::decode(&rule.encode()).unwrap()) {
                        let the = fold::name(&made("dialog.n.f.a/count", &when)).unwrap();
                        println!("fold{name} {}", written(&the, &when));
                        break;
                    }
                }
            }
        }
        _ => {
            for (what, numbers) in [("1 and 1.0", [json!(1), json!(1.0)]), ("1 and 1", [json!(1), json!(1)])] {
                let (mut several, mut refused, mut writings, mut lost) = (0, 0, 0, 0);
                let mut show = String::new();
                for name in 0..40 {
                    let mut names = BTreeSet::new();
                    let mut bad = false;
                    for called in orders(4) {
                        let rule = own(&pairs(name, &called, numbers.clone()));
                        writings += 1;
                        names.insert(fold::name(&rule).unwrap());
                        let stored = DeductiveRule::decode(&rule.encode()).unwrap();
                        if !fold::names(&stored) {
                            bad = true;
                            lost += 1;
                        }
                    }
                    if names.len() > 1 && show.is_empty() {
                        show = format!("  {names:?}");
                    }
                    several += usize::from(names.len() > 1);
                    refused += usize::from(bad);
                }
                println!("{what}: of 40 folds, {several} have several names; {refused} (in {lost} of {writings} writings) read back under a name not their own\n{show}");
            }
        }
    }
}
