//! Review of #2404: the exact spelling, by which a fold's relation is named,
//! of a rule whose equalities hold a typed and an untyped side.
//!   /home/user/target-pr/release/zz_exact
use std::collections::BTreeMap;

use dialog_query::rule::DeduceDescriptor;
use serde_json::{Value, json};

fn main() {
    let (mut apart, mut identities) = (0, 0);
    let mut show = None;
    let mut compiled = 0;
    for name in 0..40 {
        let mut spelt: BTreeMap<Vec<u8>, Value> = BTreeMap::new();
        let mut named: BTreeMap<String, ()> = BTreeMap::new();
        for order in 0..24usize {
            let mut free = vec!["a", "b", "c", "d"];
            let mut called = Vec::new();
            let mut left = order;
            for many in (1..=4).rev() {
                called.push(free.remove(left % many));
                left /= many;
            }
            let v = |at: usize| json!({"?": {"name": called[at]}});
            let typed = |at: usize| json!({"?": {"name": called[at], "type": {"type": {"entity": {}}}}});
            let read = |the: String, of: Value, is: Value| json!({"assert": {"the": {"symbol:": the}, "cardinality": "many"}, "where": {"of": of, "is": is}});
            let mut when = vec![read("log/v".into(), json!({"?": {"name": "this"}}), json!({"?": {"name": "v"}}))];
            for (one, other) in [(0, 2), (2, 0), (1, 3), (3, 1)] {
                when.push(read(format!("log/to{name}"), v(one), v(other)));
            }
            for (at, number) in [(0, json!(1)), (1, json!(1)), (2, json!(1.0)), (3, json!(1.0))] {
                when.push(read("log/n".into(), v(at), number));
            }
            when.push(json!({"assert": "==", "where": {"this": typed(0), "is": v(1)}}));
            when.push(json!({"assert": "==", "where": {"this": typed(2), "is": v(3)}}));
            if order % 2 == 1 {
                when.reverse();
            }
            let rule = json!({"deduce": [{"attribute": {"the": "out/n", "cardinality": "one"},
                "of": {"?": {"name": "this"}}, "is": {"?": {"name": "v"}}, "fold": {"apply": "count"}}], "when": when});
            let read: DeduceDescriptor = serde_json::from_value(rule.clone()).unwrap();
            match read.compile() {
                Ok(made) => {
                    compiled += 1;
                    named.insert(made.this().to_string(), ());
                    spelt.insert(made.exact_spelling().unwrap_or_default(), rule);
                }
                Err(error) => {
                    println!("refused {error}");
                    return;
                }
            }
        }
        identities += usize::from(named.len() > 1);
        if spelt.len() > 1 {
            apart += 1;
            show.get_or_insert(spelt.into_values().take(2).map(|it| it.to_string()).collect::<Vec<_>>().join("\n"));
        }
    }
    println!("{compiled} writings of 40 rules: {identities} rules with several identities, {apart} with several exact spellings\n{}", show.unwrap_or_default());
}
