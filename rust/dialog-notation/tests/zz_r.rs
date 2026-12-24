use dialog_notation::{Analyzer, Step, check};
use std::collections::BTreeMap;
const CLAIMS: &str = "(claim (:c/k keyword) :xyz.c/k) (claim (:c/e* entity) :xyz.c/e) (claim (:c/any any) :xyz.c/any) (claim (:c/n natural) :xyz.c/n) (claim (:c/i integer) :xyz.c/i) (claim (:c/t text) :xyz.c/t) (claim (:c/ren {:m [:done :todo]}) :xyz.c/ren) (claim (:out/n* natural) :xyz.out/n) (claim (:out/s* [:done :todo]) :xyz.out/s) (claim (:out/any* any) :xyz.out/any)";
fn orders(n: usize) -> Vec<Vec<usize>> { if n == 0 { return vec![vec![]]; } let mut out = vec![]; for o in orders(n - 1) { for at in 0..=o.len() { let mut o = o.clone(); o.insert(at, n - 1); out.push(o); } } out }
#[test]
fn r() {
    let sets: Vec<(&str, Vec<&str>)> = vec![
        ("R,N recursive", vec!["(concept (?x :k/b* {:m ?v}) (?x :c/e* ?y) (?y :k/b* {:m ?v}))", "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))"]),
        ("self only A,B", vec!["(concept (?x :k/b* {:m ?v}) (?x :k/b* {:m ?v}))", "(concept (?x :k/b* {:m ?v}) (?x :k/b* {:m ?v}) (?x :c/k ?v))"]),
        ("P,Q", vec!["(concept (?x :k/p* {:m ?v}) (?x :c/ren {:m ?v}))", "(concept (?x :k/q* {:m ?v}) (?x :k/q* {:m ?v}) (?x :k/p* {:m ?v}))"]),
        ("no recursion, reader of any+keyword", vec!["(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))", "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))", "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))"]),
        ("no recursion, reader before/after", vec!["(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))", "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))"]),
        ("mutual", vec!["(concept (?x :k/a* {:m ?v}) (?x :k/b* {:m ?v}))", "(concept (?x :k/b* {:m ?v}) (?x :k/a* {:m ?v}))", "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))"]),
        ("plain recursion", vec!["(concept (?x :k/b* ?v) (?x :c/e* ?y) (?y :k/b* ?v))", "(concept (?x :k/b* ?v) (?x :c/k ?v))"]),
        ("two number types", vec!["(concept (?x :k/b* {:m ?v}) (?x :c/n ?v))", "(concept (?x :k/b* {:m ?v}) (?x :c/i ?v))"]),
    ];
    for (name, set) in sets {
        // text -> id -> how, over every order and split
        let mut ids: BTreeMap<usize, BTreeMap<String, Vec<String>>> = BTreeMap::new();
        let mut refusals: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let n = set.len();
        for order in orders(n) { for split in 0..(1 << (n - 1)) {
            let mut docs: Vec<Vec<usize>> = vec![vec![order[0]]];
            for i in 1..n { if split & (1 << (i - 1)) != 0 { docs.push(vec![order[i]]); } else { docs.last_mut().unwrap().push(order[i]); } }
            let how = docs.iter().map(|d| d.iter().map(|i| ((b'A' + *i as u8) as char).to_string()).collect::<String>()).collect::<Vec<_>>().join("|");
            let mut a = Analyzer::new().unwrap();
            assert_eq!(check(&mut a, CLAIMS).refusals().count(), 0);
            for doc in &docs {
                let text: String = doc.iter().map(|i| set[*i]).collect::<Vec<_>>().join("\n");
                let c = check(&mut a, &text);
                if let Some(r) = c.refusals().next() { refusals.entry(format!("{:?}", r.refusal).chars().take(110).collect()).or_default().push(how.clone()); break; }
                let rules: Vec<String> = c.steps().iter().filter_map(|s| match s { Step::Deduce(r) => Some(r.this().to_string().chars().take(13).collect()), _ => None }).collect();
                assert_eq!(rules.len(), doc.len(), "{text}");
                for (i, id) in doc.iter().zip(rules) { ids.entry(*i).or_default().entry(id).or_default().push(how.clone()); }
            }
        } }
        println!("$ == {name}");
        for (i, by) in &ids { println!("$   {} {}: {}", (b'A' + *i as u8) as char, if by.len() == 1 { "ok" } else { "DIFFER" }, by.iter().map(|(id, how)| format!("{id} [{}]", how.join(" "))).collect::<Vec<_>>().join("  ").chars().take(300).collect::<String>()); }
        for (r, how) in &refusals { println!("$   refused {r}: {}", how.join(" ")); }
    }
}
