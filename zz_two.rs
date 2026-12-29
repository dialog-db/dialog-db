//! Review of #2404: a fold and the rule that reads it, as this commit names
//! them, for `review_two_names` in `2404-two-names.patch`. One line a rule:
//! kind, what it is, its name or entity, its body in hex.
use dialog_query::DeductiveRule;
use dialog_query::notation::fold;
use dialog_query::rule::DeduceDescriptor;
use serde_json::{Value, json};
fn var(name: &str) -> Value { json!({"?": {"name": name}}) }
fn typed(name: &str) -> Value { json!({"?": {"name": name, "type": {"type": {"entity": {}}}}}) }
fn read(the: &str, of: Value, is: Value) -> Value { json!({"assert": {"the": {"symbol:": the}, "cardinality": "many"}, "where": {"of": of, "is": is}}) }
fn rule(it: Value) -> DeductiveRule { serde_json::from_value::<DeduceDescriptor>(it).unwrap().compile().unwrap() }
fn count(the: &str, when: &[Value]) -> DeductiveRule {
    rule(json!({"deduce": [{"attribute": {"the": the, "cardinality": "one"}, "of": var("this"), "is": var("v"), "fold": {"apply": "count"}}], "when": when}))
}
fn main() {
    let v = read("log/v", var("this"), var("v"));
    let equal = |this: Value, is: Value| json!({"assert": "==", "where": {"this": this, "is": is}});
    let mut kinds: Vec<(String, Vec<Value>)> = vec![("plain".into(), vec![v.clone()])];
    // One side typed, the other not.
    kinds.push(("typed1".into(), vec![v.clone(), read("log/a", var("this"), var("a")), read("log/b", var("this"), var("b")), equal(typed("a"), var("b"))]));
    kinds.push(("typed2".into(), vec![v.clone(), read("log/a", var("this"), var("b")), read("log/b", var("this"), var("a")), equal(typed("a"), var("b"))]));
    kinds.push(("typed3".into(), vec![v.clone(), read("log/a", var("this"), var("a")), equal(typed("a"), var("b")), read("log/c", var("b"), var("c"))]));
    // Variables that could trade places.
    for size in 2..7 {
        let mut when = vec![v.clone()];
        for at in 0..size { when.push(read("log/to", var(&format!("a{at}")), var(&format!("a{}", (at + 1) % size)))); }
        kinds.push((format!("ring{size}"), when));
    }
    for (kind, when) in kinds {
        let name = fold::name(&count("dialog.n.f.a/count", &when)).unwrap();
        let fold = count(&name, &when);
        let reader = rule(json!({"deduce": [{"attribute": {"the": "app/total", "cardinality": "many"}, "of": var("this"), "is": var("n")}],
            "when": [{"assert": {"the": {"symbol:": name}, "cardinality": "one"}, "where": {"of": var("this"), "is": var("n")}}]}));
        for (what, it) in [("fold", fold), ("reader", reader)] {
            println!("{kind} {what} {name} {}", it.encode().iter().map(|it| format!("{it:02x}")).collect::<String>());
        }
    }
}
