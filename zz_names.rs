//! Review of #2404: which stored folds go by the name this commit gives them.
//!   zz_names < bodies          bodies (hex, one a line) that conclude a fold's
//!                              relation, how many are named here as they are
//!                              stored, and how many hold an equality
//!   zz_names small             folds with one equality, their names here
use std::io::BufRead as _;

use dialog_query::DeductiveRule;
use dialog_query::notation::fold;
use dialog_query::rule::DeduceDescriptor;
use serde_json::{Value, json};

fn var(name: &str) -> Value { json!({"?": {"name": name}}) }

fn main() {
    if std::env::args().nth(1).as_deref() == Some("small") {
        let read = |the: &str, of: &str, is: &str| json!({"assert": {"the": {"symbol:": the}, "cardinality": "many"}, "where": {"of": var(of), "is": var(is)}});
        let equal = |this: Value, is: Value| json!({"assert": "==", "where": {"this": this, "is": is}});
        let typed = json!({"?": {"name": "b", "type": {"type": {"entity": {}}}}});
        for (what, more) in [
            ("no equality", vec![]),
            ("?a = ?b", vec![equal(var("a"), var("b"))]),
            ("?a = ?b, ?b typed", vec![equal(var("a"), typed)]),
            ("?a = 1", vec![equal(var("a"), json!(1))]),
            ("?a = [?b]", vec![equal(var("a"), json!({"match": {"tuple": [var("b")]}}))]),
            ("?a = [?b], ?c = 1", vec![equal(var("a"), json!({"match": {"tuple": [var("b")]}})), equal(var("c"), json!(1))]),
        ] {
            let mut when = vec![read("log/v", "this", "v"), read("log/a", "this", "a"), read("log/b", "this", "b"), read("log/c", "this", "c")];
            when.extend(more);
            let rule = serde_json::from_value::<DeduceDescriptor>(json!({"deduce": [{"attribute": {"the": "dialog.n.f.a/count", "cardinality": "one"},
                "of": var("this"), "is": var("v"), "fold": {"apply": "count"}}], "when": when})).unwrap().compile();
            println!("{what}: {:?}", rule.ok().and_then(|rule| fold::name(&rule)));
        }
        return;
    }
    // `zz_names rename < bodies`: each fold under the name it has here.
    if std::env::args().nth(1).as_deref() == Some("rename") {
        for line in std::io::stdin().lock().lines() {
            let line = line.unwrap();
            let body: Vec<u8> = (0..line.len() / 2).map(|at| u8::from_str_radix(&line[2 * at..2 * at + 2], 16).unwrap()).collect();
            let rule = DeductiveRule::decode(&body).unwrap();
            let name = fold::name(&rule).unwrap();
            let is = |it: &[u8]| it.starts_with(b"dialog.n.f.");
            let head = (0..body.len() - name.len()).rev().find(|at| is(&body[*at..])).unwrap();
            let mut body = body;
            body[head..head + name.len()].copy_from_slice(name.as_bytes());
            let rule = DeductiveRule::decode(&body).unwrap();
            let body = rule.encode();
            assert!(fold::names(&DeductiveRule::decode(&body).unwrap()), "{name} {:?}", fold::name(&rule));
            println!("{}", body.iter().map(|it| format!("{it:02x}")).collect::<String>());
        }
        return;
    }
    let (mut folds, mut own, mut equal, mut moved) = (0, 0, 0, 0);
    for line in std::io::stdin().lock().lines() {
        let line = line.unwrap();
        let body: Vec<u8> = (0..line.len() / 2).map(|at| u8::from_str_radix(&line[2 * at..2 * at + 2], 16).unwrap()).collect();
        let Ok(rule) = DeductiveRule::decode(&body) else { continue };
        if fold::name(&rule).is_none() { continue }
        folds += 1;
        let holds = body.windows(9).any(|it| it == b"fassertb=");
        equal += usize::from(holds);
        if fold::names(&rule) { own += 1 } else {
            moved += usize::from(holds);
            println!("{line}");
        }
    }
    eprintln!("{folds} folds, {equal} with an equality; {own} go by their own name here; of the others {moved} hold an equality");
}
