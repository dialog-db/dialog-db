//! Scratch of a review (#2695): random rules, most of one write, each compiled
//! and, where it is accepted, asked for its heads, which `heads` makes later
//! for whoever reads a relation it concludes. Writes one line for a rule to `OUT`.
use crate::{DeduceDescriptor, DeductiveRule, DeductiveRuleDescriptor};
use serde_json::{Value as Json, json};
use std::io::Write as _;

struct Lcg(u64);
impl Lcg {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        ((self.0 >> 33) as usize) % n
    }
    fn of<'a, T>(&mut self, all: &'a [T]) -> &'a T { &all[self.below(all.len())] }
    fn one_in(&mut self, n: usize) -> bool { self.below(n) == 0 }
}

const NAMES: [&str; 9] = ["e", "v", "w", "k", "is", "of", "this", "is/key", "value"];
const TYPES: [&str; 6] = ["text:", "entity:", "integer:", "natural:", "float:", "boolean:"];

fn var(name: &str) -> Json { json!({ "?": { "name": name } }) }

fn constant(r: &mut Lcg) -> Json {
    r.of(&[json!({ "text:": "a" }), json!({ "entity:": "doc:1" }), json!({ "integer:": -4 }), json!({ "natural:": 4 }), json!({ "boolean:": true })]).clone()
}

fn term(r: &mut Lcg, constants: usize) -> Json {
    if constants > 0 && r.one_in(constants) { return constant(r); }
    let name = *r.of(&NAMES);
    match r.below(8) { 0 if r.one_in(4) => { let t = *r.of(&["text", "entity"]); json!({ "?": { "name": name, "type": { "type": { t: {} } } } }) } _ => var(name) }
}

fn within(r: &mut Lcg, deep: usize) -> Json {
    if deep == 0 || r.below(3) > 0 { return term(r, 5); }
    composite(r, deep - 1)
}

fn composite(r: &mut Lcg, deep: usize) -> Json {
    let mut held = match r.below(4) {
        0 | 1 => { let n = r.below(3); let entries: Vec<Json> = (0..n).map(|at| json!([{ "text:": format!("k{at}") }, within(r, deep)])).collect(); json!({ "map": entries }) }
        2 => { let n = r.below(3); let items: Vec<Json> = (0..n).map(|_| within(r, deep)).collect(); json!({ "tuple": items }) }
        _ => { let n = r.below(3); let items: Vec<Json> = (0..n).map(|_| within(r, deep)).collect(); json!({ "list": items }) }
    };
    if r.one_in(3) { held["..."] = var(r.of(&NAMES)); }
    held
}

fn value(r: &mut Lcg, constants: usize) -> Json {
    match r.below(5) { 0 => json!({ "match": composite(r, 2) }), _ => term(r, constants) }
}

/// A read of a plain relation or a collection, which says no type.
fn relation(r: &mut Lcg, the: Json) -> Json {
    json!({ "the": the, "cardinality": if r.one_in(2) { "one" } else { "many" } })
}

/// A variable of `names`, seldom something else.
fn bound(r: &mut Lcg, names: &[String], else_in: usize) -> Json {
    match names.is_empty() || r.one_in(else_in) { true => term(r, 2), false => var(r.of(names)) }
}

fn names(held: &Json, found: &mut Vec<String>) {
    match held {
        Json::Object(map) => {
            if let Some(name) = map.get("?").and_then(|v| v.get("name")).and_then(Json::as_str) { if !found.iter().any(|f| f == name) { found.push(name.to_string()); } }
            map.values().for_each(|v| names(v, found));
        }
        Json::Array(all) => all.iter().for_each(|v| names(v, found)),
        _ => {}
    }
}

fn attribute(r: &mut Lcg, the: Json) -> Json {
    let mut held = json!({ "the": the, "cardinality": if r.one_in(2) { "one" } else { "many" } });
    if r.one_in(3) { held["as"] = json!(r.of(&TYPES)); }
    if r.one_in(9) { held["in"] = if r.one_in(2) { json!("memory:") } else { var(r.of(&NAMES)) }; }
    held
}

fn premise(r: &mut Lcg) -> Json {
    match r.below(12) {
        0 => json!({ "assert": "==", "where": { "this": term(r, 0), "is": value(r, 3) } }),
        1 => json!({ "assert": r.of(&["<", ">="]), "where": { "of": term(r, 0), "with": term(r, 3) } }),
        2 => { let mut a = relation(r, json!({ "domain": "in.d", "keyed": "dictionary" }));
               let key = if r.one_in(3) { a["optional"] = json!(true); json!({ "text:": "k0" }) } else { term(r, 0) };
               json!({ "assert": a, "where": { "of": term(r, 9), "is": value(r, 5), "key": key } }) }
        3 => { let optional = r.one_in(2); let t = *r.of(&TYPES);
               json!({ "assert": { "with": { "title": { "the": "doc/title", "as": "text:" }, "v": { "the": "doc/v", "as": t, "optional": optional } } },
                       "where": { "this": term(r, 9), "title": term(r, 6), "v": term(r, 6) } }) }
        _ => { let the = *r.of(&["doc/a", "doc/b", "doc/c"]); let mut a = relation(r, json!({ "symbol:": the }));
               let is = if r.one_in(4) { a["optional"] = json!(true); term(r, 0) } else { value(r, 8) };
               json!({ "assert": a, "where": { "of": term(r, 12), "is": is } }) }
    }
}

fn write(r: &mut Lcg, at: usize, names: &[String]) -> Json {
    let keyed = r.one_in(4);
    let the = if keyed { json!({ "domain": format!("out.d{at}"), "keyed": if r.one_in(3) { "sequence" } else { "dictionary" } }) } else { json!(format!("out/f{at}")) };
    let mut held = json!({ "attribute": attribute(r, the), "of": bound(r, names, 10), "is": if r.one_in(6) { value(r, 4) } else { bound(r, names, 10) } });
    if keyed { held["key"] = bound(r, names, 6); }
    if r.one_in(9) { held["optional"] = json!(true); }
    if r.one_in(2) {
        let apply = *r.of(&["count", "min", "max", "distinct", "list", "sum"]);
        let mut fold = json!({ "apply": apply });
        if apply == "list" || (r.one_in(2) && matches!(apply, "min" | "max")) { fold["by"] = bound(r, names, 9); }
        held["fold"] = fold;
    }
    held
}

/// The bytes a peer would store, read back too: what it accepts has its heads.
fn said(rule: &DeductiveRule) -> String {
    let heads = match rule.heads() {
        Ok(heads) => heads.iter().map(|head| format!("{}={}", head.field.the(), head.rule.this())).collect::<Vec<_>>().join(","),
        Err(error) => format!("NO HEADS {error:?}"),
    };
    let bytes = rule.encode();
    let read = match DeductiveRule::decode(&bytes) { Ok(read) => format!("{}", read.this() == rule.this() && read.encode() == bytes), Err(error) => format!("UNREAD {error:?}") };
    format!("ok {} [{heads}] read {read}", rule.this())
}

#[test]
fn zz_heads() {
    let get = |of: &str, or: u64| std::env::var(of).ok().and_then(|s| s.parse().ok()).unwrap_or(or);
    let mut r = Lcg(get("SEED", 1));
    let mut out = std::io::BufWriter::new(std::fs::File::create(std::env::var("OUT").unwrap()).unwrap());
    for at in 0..get("COUNT", 100000) {
        let when: Vec<Json> = (0..1 + r.below(4)).map(|_| premise(&mut r)).collect();
        let unless: Vec<Json> = if r.one_in(6) { vec![premise(&mut r)] } else { vec![] };
        let mut named = Vec::new();
        names(&json!(when), &mut named);
        let mut held = json!({ "when": when });
        if !unless.is_empty() { held["unless"] = json!(unless); }
        let concept = r.one_in(8);
        if concept {
            let mut a = attribute(&mut r, json!("out/f0"));
            if r.one_in(9) { a["optional"] = json!(true); }
            let field = named.get(r.below(5)).cloned().unwrap_or("v".into());
            let field = field.as_str();
            held["deduce"] = json!({ "with": { field: a } });
            if r.one_in(3) { let apply = *r.of(&["count", "sum", "max", "min"]); let of = bound(&mut r, &named, 9); held["reduce"] = json!({ field: { "apply": apply, "of": of } }); }
        } else {
            let n = if r.one_in(4) { 2 } else { 1 };
            held["deduce"] = json!((0..n).map(|at| write(&mut r, at, &named)).collect::<Vec<_>>());
        }
        let compiled = std::panic::catch_unwind(|| if concept {
            serde_json::from_value::<DeductiveRuleDescriptor>(held.clone()).map(|rule| rule.compile())
        } else {
            serde_json::from_value::<DeduceDescriptor>(held.clone()).map(|rule| rule.compile())
        });
        let said = match compiled {
            Err(_) => "PANIC".to_string(),
            Ok(Err(error)) => format!("json {error}"),
            Ok(Ok(Err(error))) => format!("no {error:?}"),
            Ok(Ok(Ok(rule))) => said(&rule),
        };
        writeln!(out, "{at}\t{}\t{held}", said.replace(['\n', '\t'], " ")).unwrap();
    }
}

/// A stored rule whose key variable says it is an entity, as a peer may write it.
#[test]
fn zz_typed_key() {
    let of = |kind: &str| json!({ "deduce": [{ "attribute": { "the": "out/f0", "cardinality": "one" }, "of": var("e"), "is": var("v") }],
        "when": [{ "assert": { "the": { "domain": "in.d", "keyed": "dictionary" }, "cardinality": "many" },
                   "where": { "of": var("e"), "is": var("v"), "key": { "?": { "name": "k", "type": { "type": { kind: {} } } } } } }] });
    let rule = serde_json::from_value::<DeduceDescriptor>(of("text")).unwrap().compile().unwrap();
    let bytes = rule.encode();
    let from: &[u8] = b"dtext";
    let at = bytes.windows(5).position(|w| w == from).unwrap();
    let mut changed = bytes[..at].to_vec();
    changed.extend(b"fentity");
    changed.extend(&bytes[at + 5..]);
    let read = std::panic::catch_unwind(|| DeductiveRule::decode(&changed).map(|r| r.this().to_string()).map_err(|e| format!("{e:?}")));
    eprintln!("DECODE {:?}", read.map_err(|_| "PANIC"));
}
