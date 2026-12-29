//! Review of #2465: how long a rule takes to compile and to plan that reads
//! concepts of many fields. zz_wide KIND FIELDS CONCEPTS; KIND: apart (each field
//! a relation of its own), alike (all one relation).
use dialog_query::{Environment, rule::DeductiveRuleDescriptor};
use serde_json::{Value, json};
fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (kind, fields, concepts) = (&args[1], args[2].parse::<usize>().unwrap(), args[3].parse::<usize>().unwrap());
    let var = |name: String| json!({"?": {"name": name}});
    let when: Vec<Value> = (0..concepts).map(|c| {
        let mut with = serde_json::Map::new(); let mut at = serde_json::Map::new();
        at.insert("this".into(), var("this".into()));
        for f in 0..fields {
            let the = if kind == "alike" { "app.w/one".to_string() } else { format!("app.w{c}/f{f}") };
            with.insert(format!("f{f}"), json!({"the": the, "as": "text:"}));
            at.insert(format!("f{f}"), var(if c == 0 && f == 0 { "out".into() } else { format!("v{c}x{f}") }));
        }
        json!({"assert": {"with": with}, "where": at})
    }).collect();
    let rule = json!({"deduce": {"with": {"out": {"the": "app/out", "as": "text:"}}}, "when": when});
    let mut best = (f64::MAX, f64::MAX);
    for _ in 0..3 {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(rule.clone()).unwrap();
        let start = std::time::Instant::now();
        let compiled = descriptor.compile().unwrap();
        let compile = start.elapsed().as_secs_f64();
        let start = std::time::Instant::now();
        let _ = compiled.this();
        let _ = compiled.plan(&Environment::new());
        best = (best.0.min(compile), best.1.min(start.elapsed().as_secs_f64()));
        if compile > 10. { break }
    }
    println!("compile {:.4} s, plan {:.4} s", best.0, best.1);
}
