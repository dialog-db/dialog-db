//! Random rules of two or three writes: each one taken whose head cannot be made (#2320).
//! `CASES=200000 cargo test -p dialog-query --test zz_heads -- --nocapture`
use dialog_query::rule::DeduceDescriptor;
use serde_json::{Value as J, json};
use std::collections::BTreeMap;
fn var(n: &str) -> J {
    json!({"?":{"name":n}})
}
struct R(u64);
impl R {
    fn n(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
    fn of<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.n(of.len())]
    }
}
const T: &[&str] = &[
    "",
    "",
    "text:",
    "text:",
    "natural:",
    "natural:",
    "float:",
    "decimal:2",
    "entity:",
    "bytes:",
];
const V: &[&str] = &["a", "b", "c", "d"];
#[test]
fn probe() {
    let cases: u64 = std::env::var("CASES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(20000);
    let mut refused: BTreeMap<String, usize> = BTreeMap::new();
    let (mut taken, mut heads_ok) = (0, 0);
    let mut bad: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    let mut kinds: BTreeMap<String, usize> = BTreeMap::new();
    for seed in 1..=cases {
        let mut r = R(seed.wrapping_mul(0x9E3779B97F4A7C15));
        for _ in 0..4 {
            r.n(2);
        }
        let mut when = vec![];
        // Each variable is read, so a head finds it bound.
        let subject = "s";
        for (at, is) in V.iter().enumerate() {
            when.push(match r.n(5) {
                0 => json!({"assert":{"the":{"domain":format!("doc{at}"),"keyed":"dictionary"},"cardinality":"many"},"where":{"of":var(subject),"key":var(is),"is":var(&format!("e{at}"))}}),
                1 => json!({"assert":{"the":{"symbol:":format!("doc/f{at}")},"cardinality":"many"},"where":{"of":var(is),"is":var(&format!("e{at}"))}}),
                _ => { let t = if r.n(3) > 0 { "" } else { r.of(T) }; if t.is_empty() { json!({"assert":{"the":{"symbol:":format!("doc/f{at}")},"cardinality":"many"},"where":{"of":var(subject),"is":var(is)}}) } else { json!({"assert":{"with":{"value":{"the":format!("doc/f{at}"),"as":t,"cardinality":"many"}}},"where":{"this":var(subject),"value":var(is)}}) } }
            });
        }
        for _ in 0..r.n(3) {
            when.push(match r.n(6) {
                0..=2 => json!({"assert":"==","where":{"this":var(r.of(V)),"is":var(r.of(V))}}),
                3 => json!({"assert":"math/sum","where":{"of":var(r.of(V)),"with":1,"is":var(r.of(V))}}),
                4 => json!({"assert":"coalesce","where":{"source":var(r.of(V)),"fallback":var(r.of(V)),"is":var(r.of(V))}}),
                _ => json!({"assert":"text/length","where":{"of":var(r.of(V)),"is":var(r.of(V))}}),
            });
        }
        let mut deduce = vec![];
        for at in 0..2 + r.n(2) {
            let keyed = r.n(3) == 0;
            let the = if keyed {
                json!({"domain":format!("out.d{at}"),"keyed":"dictionary"})
            } else {
                json!(format!("out/f{at}"))
            };
            let mut w = json!({"attribute":{"the":the,"cardinality":"many"},"of":var(if r.n(2) == 0 { "s" } else { r.of(V) }),"is":var(r.of(V))});
            let t = r.of(T);
            if !t.is_empty() {
                w["attribute"]["as"] = json!(t);
            }
            if keyed {
                w["key"] = var(r.of(V));
            }
            deduce.push(w);
        }
        let make = |deduce: &J| {
            serde_json::from_value::<DeduceDescriptor>(json!({"deduce": deduce, "when": when}))
                .map_err(|e| e.to_string())
                .and_then(|d| d.compile().map_err(|e| e.to_string()))
        };
        let rule = match make(&json!(deduce)) {
            Ok(rule) => rule,
            Err(e) => {
                let e = e
                    .split("head field")
                    .next()
                    .unwrap_or("")
                    .chars()
                    .filter(|c| !c.is_ascii_digit())
                    .skip(0)
                    .take(400)
                    .collect::<String>();
                let key = if e.contains("concept:") {
                    "rule".to_string()
                } else {
                    e.chars().take(70).collect()
                };
                *refused.entry(key).or_insert(0usize) += 1;
                continue;
            }
        };
        taken += 1;
        match rule.heads() {
            Ok(_) => heads_ok += 1,
            Err(e) => {
                let alone: Vec<bool> = deduce.iter().map(|w| make(&json!([w])).is_ok()).collect();
                let e = e.to_string();
                let why = e
                    .split("head field")
                    .last()
                    .unwrap_or("")
                    .chars()
                    .take(170)
                    .collect::<String>();
                *kinds.entry(format!("{alone:?}")).or_default() += 1;
                let s = format!(
                    "seed {seed} alone {alone:?} why {why}\n   {}\n   {}",
                    json!(deduce),
                    json!(when)
                );
                bad.entry(s.len()).or_default().push(s);
            }
        }
        if let Ok(p) = std::env::var("ALONE")
            && !p.is_empty()
        {
            for (at, w) in deduce.iter().enumerate() {
                if let Err(e) = make(&json!([w])) {
                    println!(
                        "ALONE {seed} write {at} refused alone, taken beside: {}",
                        e.chars().take(200).collect::<String>()
                    );
                }
            }
        }
    }
    let mut refused: Vec<_> = refused.into_iter().collect();
    refused.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
    refused.truncate(8);
    println!("REFUSED {refused:?}");
    println!("taken {taken} heads made {heads_ok} kinds {kinds:?}");
    for s in bad.values().flatten().take(12) {
        println!("{s}");
    }
}
