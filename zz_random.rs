//! Review of #2404: random rules with much symmetry against a slow oracle.
//!
//! Build with `sh build.sh` (README.md), then
//!   SEED=1 RULES=4000 MAXV=6 /home/user/target-pr/release/zz_random
//! `DUMP=file` writes the oracle's form and the identity of each rule, so two
//! commits can be compared. `NUMBERS=1` adds 1 and 1.0 (exact spelling only),
//! `TYPED=1` types some terms, `TWICE=1` writes a premise twice at times.
//!
//! A rule is a tree of ordered and unordered nodes over numbered variables. It
//! is closed under a random permutation of its variables, so that it has
//! symmetries, and sometimes broken by one more premise. The oracle writes it
//! under every naming of its variables, each unordered node sorted, and takes
//! the least. Two rules must share an identity exactly where that is equal.


use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;

use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::{DeductiveRule, InductiveRule};
use serde_json::{Value, json};

struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
    fn chance(&mut self, odds: usize) -> bool {
        self.below(odds) == 0
    }
    fn shuffle<T>(&mut self, items: &mut [T]) {
        for at in (1..items.len()).rev() {
            let other = self.below(at + 1);
            items.swap(at, other);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum N {
    /// A variable, and the type written with it.
    V(usize, u8),
    C(&'static str),
    Blank,
    /// Parts in order.
    T(String, Vec<N>),
    /// Parts in no order.
    B(String, Vec<N>),
}
use N::*;

fn t(tag: &str, parts: Vec<N>) -> N {
    T(tag.into(), parts)
}
fn b(tag: &str, mut parts: Vec<N>) -> N {
    parts.sort();
    parts.dedup();
    B(tag.into(), parts)
}

impl N {
    fn map(&self, to: &[usize]) -> N {
        match self {
            V(at, kind) => V(to[*at], *kind),
            T(tag, parts) => T(tag.clone(), parts.iter().map(|it| it.map(to)).collect()),
            B(tag, parts) => b(tag, parts.iter().map(|it| it.map(to)).collect()),
            other => other.clone(),
        }
    }
    fn uses(&self, uses: &mut [usize]) {
        match self {
            V(at, _) => uses[*at] += 1,
            T(_, parts) | B(_, parts) => parts.iter().for_each(|it| it.uses(uses)),
            _ => {}
        }
    }
    fn written(&self, to: &[usize], into: &mut String) {
        match self {
            V(at, kind) => {
                into.push((b'A' + to[*at] as u8) as char);
                into.push((b'0' + kind) as char);
            }
            C(text) => into.push_str(text),
            Blank => into.push('_'),
            T(tag, parts) => {
                into.push_str(tag);
                into.push('(');
                for part in parts {
                    part.written(to, into);
                    into.push(' ');
                }
                into.push(')');
            }
            B(tag, parts) => {
                into.push_str(tag);
                into.push('{');
                let mut texts: Vec<String> = parts
                    .iter()
                    .map(|part| {
                        let mut text = String::new();
                        part.written(to, &mut text);
                        text
                    })
                    .collect();
                texts.sort();
                texts.iter().for_each(|text| {
                    into.push_str(text);
                    into.push(' ');
                });
                into.push('}');
            }
        }
    }
}

fn permutations(count: usize) -> Vec<Vec<usize>> {
    let mut all = vec![vec![]];
    for at in 0..count {
        all = all
            .into_iter()
            .flat_map(|it: Vec<usize>| {
                (0..=it.len()).map(move |place| {
                    let mut it = it.clone();
                    it.insert(place, at);
                    it
                })
            })
            .collect();
    }
    all
}

/// The least writing of `rule` under every naming.
fn oracle(rule: &N, all: &[Vec<usize>]) -> String {
    let mut best: Option<String> = None;
    let mut text = String::new();
    for to in all {
        text.clear();
        rule.written(to, &mut text);
        if best.as_ref().is_none_or(|best| text < *best) {
            best = Some(text.clone());
        }
    }
    best.unwrap()
}

/// `node` and its images under `sigma`, over and over.
fn closed(node: N, sigma: &[usize]) -> Vec<N> {
    let mut found = vec![node];
    loop {
        let next = found.last().unwrap().map(sigma);
        if found.contains(&next) {
            return found;
        }
        found.push(next);
    }
}

struct Draw<'r> {
    random: &'r mut Random,
    count: usize,
    sigma: Vec<usize>,
    /// Variables are numbers and never entities.
    numbers: bool,
    exact: bool,
}

impl Draw<'_> {
    fn v(&mut self) -> N {
        let kind = match (self.numbers, self.random.below(12)) {
            (false, 0) if env("TYPED", 0) == 1 => 1,
            _ => 0,
        };
        V(self.random.below(self.count), kind)
    }
    fn plain(&mut self) -> N {
        V(self.random.below(self.count), 0)
    }
    fn of(&mut self) -> N {
        if self.numbers || self.random.chance(6) {
            Blank
        } else {
            self.plain()
        }
    }
    /// A pattern; one that builds may hold a set with alike members.
    fn pattern(&mut self, builds: bool, depth: usize) -> N {
        let leaf = |it: &mut Self| match it.random.below(8) {
            0 if !builds => Blank,
            1 => C("1"),
            2 | 3 if depth > 0 => it.pattern(builds, depth - 1),
            _ => it.v(),
        };
        match self.random.below(if builds { 7 } else { 4 }) {
            0 | 1 => {
                let parts = (0..1 + self.random.below(3)).map(|_| leaf(self)).collect();
                t("tuple", parts)
            }
            2 => {
                let parts = (0..1 + self.random.below(2)).map(|_| leaf(self)).collect();
                t("map", parts)
            }
            3 => {
                let mut parts: Vec<N> = (0..1 + self.random.below(2)).map(|_| leaf(self)).collect();
                parts.push(self.plain());
                t("rest", parts)
            }
            _ => {
                let mut members = Vec::new();
                for _ in 0..1 + self.random.below(2) {
                    let member = leaf(self);
                    match self.random.chance(4) {
                        true => members.push(member),
                        false => members.extend(closed(member, &self.sigma)),
                    }
                }
                b("members", members)
            }
        }
    }
    fn concept(&mut self) -> N {
        let mut fields = Vec::new();
        for _ in 0..1 + self.random.below(2) {
            let name = ["log/a", "log/a", "log/b"][self.random.below(3)];
            let field = match self.random.below(6) {
                0 | 1 => t(&format!("f {name}"), vec![self.v()]),
                2 => t(&format!("f {name}"), vec![self.pattern(false, 1)]),
                3 => t("k log.to", vec![self.v(), self.plain()]),
                _ if !self.numbers => t(&format!("l {name}"), vec![self.plain(), self.plain()]),
                _ => t(&format!("f {name}"), vec![self.v()]),
            };
            match self.random.chance(5) {
                true => fields.push(field),
                false => fields.extend(closed(field, &self.sigma)),
            }
        }
        let of = match self.random.chance(2) {
            true => Blank,
            false => self.of(),
        };
        t("concept", vec![of, b("fields", fields)])
    }
    fn premise(&mut self) -> N {
        let name = ["log/p", "log/q", "log/r"][self.random.below(3)];
        let premise = match self.random.below(17) {
            0..=4 => t(&format!("read {name}"), vec![self.of(), self.v()]),
            5 => t(&format!("read {name}"), vec![self.of(), self.pattern(false, 1)]),
            6 if !self.numbers => {
                t(&format!("in {name}"), vec![self.of(), self.v(), self.plain()])
            }
            7 => t("keyed log.k", vec![self.of(), self.v(), self.plain()]),
            8 | 9 => self.concept(),
            10 => b("==", vec![self.v(), self.v()]),
            11 | 12 => t("=", vec![self.plain(), self.pattern(true, 2)]),
            13 if self.numbers => t("<", vec![self.plain(), self.plain()]),
            14 | 15 if self.numbers => {
                t("math/sum", vec![self.plain(), self.plain(), self.plain()])
            }
            16 if self.exact => {
                let one = [C("1"), C("1.0")][self.random.below(2)].clone();
                t("in2 log/n", vec![self.of(), one])
            }
            _ => t(&format!("read {name}"), vec![self.of(), self.v()]),
        };
        match self.random.chance(6) {
            true => t("unless", vec![premise]),
            false => premise,
        }
    }
    fn write(&mut self, folds: bool) -> N {
        let name = ["out/x", "out/x", "out/y"][self.random.below(3)];
        let of = match self.numbers {
            true => C("ent"),
            false => self.plain(),
        };
        match self.random.below(6) {
            0 | 1 => t(&format!("w {name}"), vec![of, self.plain()]),
            2 => t("wk out.k", vec![of, self.plain(), self.plain()]),
            3 if folds => t("fold count", vec![of, self.plain()]),
            4 if folds => t("fold list", vec![of, self.plain(), self.plain()]),
            _ => t(&format!("w {name}"), vec![of, self.pattern(true, 2)]),
        }
    }
}

/// A rule: its premises, what it writes and what it retracts.
fn generate(random: &mut Random, most: usize, exact: bool) -> Option<(usize, N)> {
    let count = 2 + random.below(most - 1);
    let mut sigma: Vec<usize> = (0..count).collect();
    match random.below(4) {
        0 => random.shuffle(&mut sigma),
        1 => sigma = (0..count).map(|at| (at + 1) % count).collect(),
        2 => sigma = (0..count).map(|at| if (at ^ 1) < count { at ^ 1 } else { at }).collect(),
        _ => {
            let half = count / 2;
            sigma = (0..count).map(|at| if at < 2 * half { (at + half) % (2 * half) } else { at }).collect();
        }
    }
    let numbers = random.chance(4);
    let retracts = random.chance(3);
    let mut draw = Draw { random, count, sigma: sigma.clone(), numbers, exact };
    let mut premises: Vec<N> = (0..count).map(|at| t("read log/held", vec![Blank, V(at, 0)])).collect();
    if exact {
        for at in 0..count {
            if draw.random.chance(3) {
                let one = [C("1"), C("1.0")][draw.random.below(2)].clone();
                premises.push(t("=", vec![V(at, 0), t("tuple", vec![one, Blank])]));
            }
        }
    }
    for _ in 0..1 + draw.random.below(3) {
        let premise = draw.premise();
        premises.extend(closed(premise, &sigma));
    }
    if draw.random.chance(3) {
        premises.push(draw.premise());
    }
    let mut writes = Vec::new();
    let write = draw.write(false);
    let folds = !retracts && !numbers && count > 2 && draw.random.chance(5);
    if folds {
        let mut own: Vec<usize> = (0..count).collect();
        draw.random.shuffle(&mut own);
        let own: Vec<N> = own.into_iter().map(|at| V(at, 0)).collect();
        writes.push(match draw.random.chance(2) {
            true => t("fold count", own[..2].to_vec()),
            false => t("fold list", own[..3].to_vec()),
        });
    } else {
        writes.extend(closed(write, &sigma));
    }
    if !folds && draw.random.chance(4) {
        writes.push(draw.write(false));
    }
    let mut taken = Vec::new();
    if retracts {
        let write = draw.write(false);
        taken.extend(closed(write, &sigma));
    }
    let rule = t("rule", vec![b("when", premises), b("assert", writes), b("retract", taken)]);
    let mut uses = vec![0; count];
    rule.uses(&mut uses);
    uses.iter().all(|uses| *uses > 1).then_some((count, rule))
}

struct Writer<'r> {
    random: &'r mut Random,
    names: Vec<String>,
}

impl Writer<'_> {
    fn shuffled<'n>(&mut self, parts: &'n [N]) -> Vec<&'n N> {
        let mut parts: Vec<&N> = parts.iter().collect();
        self.random.shuffle(&mut parts);
        parts
    }
    fn within(&mut self, node: &N) -> Value {
        match node {
            V(at, 0) => json!({"?": {"name": self.names[*at]}}),
            V(at, _) => json!({"?": {"name": self.names[*at], "type": {"type": {"entity": {}}}}}),
            Blank => json!({"?": {}}),
            C("1") => json!(1),
            C("1.0") => json!(1.0),
            C(_) => json!({"entity:": "ent:one"}),
            T(tag, parts) => {
                let written: Vec<Value> = parts.iter().map(|it| self.within(it)).collect();
                match tag.as_str() {
                    "tuple" => json!({"tuple": written}),
                    "map" => json!({"map": written.into_iter().enumerate()
                        .map(|(at, it)| json!([{"text:": format!("k{at}")}, it])).collect::<Vec<_>>()}),
                    "rest" => {
                        let (rest, items) = written.split_last().unwrap();
                        json!({"tuple": items, "...": rest})
                    }
                    other => panic!("{other}"),
                }
            }
            B(_, parts) => {
                let parts = self.shuffled(parts);
                json!({"members": parts.into_iter().map(|it| self.within(it)).collect::<Vec<_>>()})
            }
        }
    }
    fn term(&mut self, node: &N) -> Value {
        match node {
            T(..) | B(..) => json!({"match": self.within(node)}),
            _ => self.within(node),
        }
    }
    fn premise(&mut self, node: &N) -> Value {
        let (T(tag, parts) | B(tag, parts)) = node else { panic!() };
        let (kind, name) = tag.split_once(' ').unwrap_or((tag, ""));
        if kind == "concept" {
            let B(_, fields) = &parts[1] else { panic!() };
            let fields = self.shuffled(fields);
            let mut called: Vec<usize> = (0..2 * fields.len()).collect();
            self.random.shuffle(&mut called);
            let mut with = serde_json::Map::new();
            let mut bound = serde_json::Map::new();
            bound.insert("this".into(), self.term(&parts[0]));
            for (at, field) in fields.iter().enumerate() {
                let T(tag, held) = field else { panic!() };
                let (kind, name) = tag.split_once(' ').unwrap();
                let (own, slot) = (format!("f{}", called[2 * at]), format!("f{}", called[2 * at + 1]));
                let mut descriptor = json!({"the": name, "cardinality": "many"});
                match kind {
                    "f" => {}
                    "k" => {
                        descriptor = json!({"the": {"domain": name, "keyed": "dictionary"}});
                        bound.insert(format!("{own}/key"), self.term(&held[1]));
                    }
                    _ => {
                        descriptor["as"] = "entity:".into();
                        descriptor["in"] = json!({"?": {"name": slot}});
                        bound.insert(slot, self.term(&held[1]));
                    }
                }
                bound.insert(own.clone(), self.term(&held[0]));
                with.insert(own, descriptor);
            }
            return json!({"assert": {"with": with}, "where": bound});
        }
        let given: Vec<&N> = match node {
            B(..) => {
                let mut parts = self.shuffled(parts);
                if parts.len() == 1 {
                    parts.push(parts[0]);
                }
                parts
            }
            _ => parts.iter().collect(),
        };
        let held: Vec<Value> = given.into_iter().map(|it| self.term(it)).collect();
        match kind {
            "read" | "in2" => json!({"assert": {"the": {"symbol:": name}, "cardinality": "many"},
                "where": {"of": held[0], "is": held[1]}}),
            "in" => json!({"assert": {"the": {"symbol:": name}, "cardinality": "many"},
                "where": {"of": held[0], "is": held[1], "in": held[2]}}),
            "keyed" => json!({"assert": {"the": {"domain": name, "keyed": "dictionary"}, "cardinality": "many"},
                "where": {"of": held[0], "is": held[1], "key": held[2]}}),
            "==" | "=" => json!({"assert": "==", "where": {"this": held[0], "is": held[1]}}),
            "<" => json!({"assert": "<", "where": {"of": held[0], "with": held[1]}}),
            "math/sum" => json!({"assert": "math/sum", "where": {"of": held[0], "with": held[1], "is": held[2]}}),
            other => panic!("{other}"),
        }
    }
    fn write(&mut self, node: &N) -> Value {
        let T(tag, parts) = node else { panic!() };
        let (kind, name) = tag.split_once(' ').unwrap();
        let held: Vec<Value> = parts.iter().map(|it| self.term(it)).collect();
        let the = |name: &str| json!({"the": name, "cardinality": "many"});
        match (kind, name) {
            ("w", name) => json!({"attribute": the(name), "of": held[0], "is": held[1]}),
            ("wk", name) => json!({"attribute": {"the": {"domain": name, "keyed": "dictionary"}, "cardinality": "many"},
                "of": held[0], "is": held[1], "key": held[2]}),
            (_, "count") => json!({"attribute": {"the": "out/n", "cardinality": "one"}, "of": held[0], "is": held[1],
                "fold": {"apply": "count"}}),
            _ => json!({"attribute": {"the": "out/l", "cardinality": "one"}, "of": held[0], "is": held[1],
                "fold": {"apply": "list", "by": held[2]}}),
        }
    }
}

fn spell(count: usize, rule: &N, random: &mut Random) -> Value {
    let mut pool: Vec<String> = ["x", "y", "z", "a", "b", "f0", "f1", "~0", "~1", "~2", "k0", "k", "zz", "longer"]
        .iter().map(|it| it.to_string()).collect();
    random.shuffle(&mut pool);
    pool.truncate(count);
    let T(_, sides) = rule else { panic!() };
    let sides: Vec<&Vec<N>> = sides.iter().map(|it| match it { B(_, parts) => parts, _ => panic!() }).collect();
    let mut writer = Writer { random, names: pool };
    let (mut when, mut unless) = (Vec::new(), Vec::new());
    for premise in writer.shuffled(sides[0]) {
        match premise {
            T(tag, inner) if tag == "unless" => unless.push(writer.premise(&inner[0])),
            premise => when.push(writer.premise(premise)),
        }
    }
    // Now and then a premise is written twice.
    if !when.is_empty() && writer.random.chance(8) && env("TWICE", 0) == 1 {
        when.push(when[0].clone());
    }
    let assert: Vec<Value> = writer.shuffled(sides[1]).into_iter().map(|it| writer.write(it)).collect();
    let retract: Vec<Value> = writer.shuffled(sides[2]).into_iter().map(|it| writer.write(it)).collect();
    let mut written = match retract.is_empty() {
        true => json!({"deduce": assert, "when": when}),
        false => json!({"induce": {"assert": assert, "retract": retract}, "when": when}),
    };
    if !unless.is_empty() {
        written["unless"] = unless.into();
    }
    written
}

/// The identity, the body and the exact spelling, and what the body reads
/// back as.
fn compile(written: &Value) -> Result<(String, Vec<u8>, Option<Vec<u8>>, String), String> {
    let error = |error: &dyn std::fmt::Display| error.to_string();
    if written.get("deduce").is_some() {
        let rule: DeduceDescriptor = serde_json::from_value(written.clone()).map_err(|it| error(&it))?;
        let rule = rule.compile().map_err(|it| error(&it))?;
        let body = rule.encode();
        let read = DeductiveRule::decode(&body).map_or_else(|it| format!("no body: {it}"), |it| it.this().to_string());
        Ok((rule.this().to_string(), body, rule.exact_spelling(), read))
    } else {
        let rule: InduceDescriptor = serde_json::from_value(written.clone()).map_err(|it| error(&it))?;
        let rule = rule.compile().map_err(|it| error(&it))?;
        let body = rule.encode();
        let read = InductiveRule::decode(&body).map_or_else(|it| format!("no body: {it}"), |it| it.this().to_string());
        Ok((rule.this().to_string(), body, None, read))
    }
}

/// What goes wrong with `rule` among `tries` writings of it, if anything.
fn fault(count: usize, rule: &N, exact: bool, tries: usize) -> Option<(&'static str, String)> {
    let mut random = Random(11);
    let first = spell(count, rule, &mut random);
    let known = compile(&first);
    if let Ok(known) = &known {
        if known.3 != known.0 {
            return Some(("body reads back as another", format!("{}\n{first}", known.3)));
        }
    }
    for _ in 0..tries {
        let again = spell(count, rule, &mut random);
        let other = compile(&again);
        let what = match (&known, &other) {
            (Ok(one), Ok(two)) if one.0 != two.0 => "split",
            (Ok(one), Ok(two)) if !exact && one.1 != two.1 => "another body",
            (Ok(one), Ok(two)) if one.2 != two.2 => "exact spelling split",
            (Ok(_), Err(_)) | (Err(_), Ok(_)) => "refused in one spelling only",
            _ => continue,
        };
        let error = known.as_ref().err().or(other.as_ref().err()).cloned().unwrap_or_default();
        return Some((what, format!("{error}\n{first}\n{again}")));
    }
    None
}

/// Every tree one part smaller.
fn smaller(node: &N) -> Vec<N> {
    let (T(tag, parts) | B(tag, parts)) = node else { return vec![] };
    let bag = matches!(node, B(..));
    let make = |parts: Vec<N>| if bag { b(tag, parts) } else { t(tag, parts) };
    let mut found = Vec::new();
    if bag || tag == "tuple" {
        for at in 0..parts.len() {
            let mut parts = parts.clone();
            parts.remove(at);
            if bag && tag == "retract" || !parts.is_empty() {
                found.push(make(parts));
            }
        }
    }
    for at in 0..parts.len() {
        for less in smaller(&parts[at]) {
            let mut parts = parts.clone();
            parts[at] = less;
            found.push(make(parts));
        }
    }
    found
}

/// The smallest rule that goes wrong as `rule` does.
fn shrink(count: usize, mut rule: N, what: &str, exact: bool) -> N {
    'again: loop {
        for less in smaller(&rule) {
            if fault(count, &less, exact, 24).is_some_and(|it| it.0 == what) {
                rule = less;
                continue 'again;
            }
        }
        return rule;
    }
}

fn env(name: &str, or: usize) -> usize {
    std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or)
}


fn main() {
    let (seed, rules, most) = (env("SEED", 1), env("RULES", 2000), env("MAXV", 6));
    let exact = env("NUMBERS", 0) == 1;
    let threads = env("THREADS", 4);
    let shrinks = env("SHRINK", 3);
    let mut found: Vec<(String, String, String, String, usize)> = Vec::new();
    let mut refused: BTreeMap<String, usize> = BTreeMap::new();
    let mut faults: BTreeMap<&str, Vec<(usize, String)>> = BTreeMap::new();
    let workers: Vec<_> = (0..threads)
        .map(|worker| {
            std::thread::spawn(move || {
                let mut random = Random((seed * 1000 + worker) as u64 * 7919);
                let all: Vec<Vec<Vec<usize>>> = (0..=most).map(permutations).collect();
                let (mut found, mut refused, mut faults) = (Vec::new(), BTreeMap::new(), Vec::new());
                let mut shrunk: BTreeMap<&str, Vec<(usize, N)>> = BTreeMap::new();
                let mut made = 0;
                while made < rules / threads {
                    let Some((count, rule)) = generate(&mut random, most, exact) else { continue };
                    made += 1;
                    if let Some((what, _)) = fault(count, &rule, exact, 5) {
                        shrunk.entry(what).or_insert_with(Vec::new).push((count, rule.clone()));
                    }
                    let first = spell(count, &rule, &mut random);
                    let known = match compile(&first) {
                        Ok(known) => known,
                        Err(error) => {
                            let short: String = error.split(['?', '{', '`']).next().unwrap().chars().take(110).collect();
                            let short = match short.split_once("variable ") { Some((it, _)) => it.to_string(), None => short };
                            *refused.entry(short).or_insert(0) += 1;
                            continue;
                        }
                    };
                    let mut symmetries = 0;
                    let mut own = String::new();
                    rule.written(&all[count][0], &mut own);
                    let mut text = String::new();
                    for to in &all[count] {
                        text.clear();
                        rule.written(to, &mut text);
                        symmetries += usize::from(text == own);
                    }
                    found.push((oracle(&rule, &all[count]), known.0, format!("{:x}", known.2.map_or(0, |it| it.iter().fold(7u64, |sum, byte| sum.wrapping_mul(1099511628211) ^ *byte as u64))), first.to_string(), symmetries));
                }
                for (what, rules) in shrunk {
                    for (at, (count, rule)) in rules.into_iter().enumerate() {
                        let text = match at < shrinks {
                            true => {
                                let least = shrink(count, rule, what, exact);
                                let mut text = String::new();
                                least.written(&(0..count).collect::<Vec<_>>(), &mut text);
                                format!("{text}\n{}", fault(count, &least, exact, 24).unwrap().1)
                            }
                            false => "x".repeat(100_000),
                        };
                        faults.push((what, text));
                    }
                }
                (found, refused, faults)
            })
        })
        .collect();
    for worker in workers {
        let (some, not, bad) = worker.join().unwrap();
        found.extend(some);
        for (why, count) in not {
            *refused.entry(why).or_default() += count;
        }
        for (what, text) in bad {
            faults.entry(what).or_default().push((text.len(), text));
        }
    }
    let mut by_oracle: BTreeMap<&str, (&str, &str)> = BTreeMap::new();
    let mut by_identity: BTreeMap<&str, (&str, &str)> = BTreeMap::new();
    let mut again = 0;
    for (oracle, identity, _, written, _) in &found {
        let (known, first) = by_oracle.entry(oracle).or_insert((identity, written));
        if known != identity {
            let text = format!("{oracle}\n{first}\n{written}");
            faults.entry("one form, two identities").or_default().push((text.len(), text));
        }
        let (known, first) = by_identity.entry(identity).or_insert((oracle, written));
        if known != oracle {
            let text = format!("{known}\n{oracle}\n{first}\n{written}");
            faults.entry("merged: two forms, one identity").or_default().push((text.len(), text));
        } else {
            again += 1;
        }
    }
    let mut kinds: BTreeMap<String, usize> = BTreeMap::new();
    for (oracle, ..) in &found {
        for tag in ["read", "in log", "keyed", "concept", "f log", "k log", "l log", "==", "=(", "<", "math/sum", "unless",
            "tuple", "map", "rest", "members", "w out", "wk", "fold count", "fold list"] {
            if oracle.contains(tag) {
                *kinds.entry(tag.to_string()).or_default() += 1;
            }
        }
        if !oracle.contains("retract{}") {
            *kinds.entry("retract".into()).or_default() += 1;
        }
    }
    println!("  holding {kinds:?}");
    let symmetrical = found.iter().filter(|it| it.4 > 1).count();
    println!("seed {seed}: {} compiled, {} with a symmetry, {} forms, {} identities, {} met again; {} refused",
        found.len(), symmetrical, by_oracle.len(), by_identity.len(), again - by_identity.len(), refused.values().sum::<usize>());
    let mut most_refused: Vec<_> = refused.iter().map(|(why, count)| (count, why)).collect();
    most_refused.sort();
    for (count, why) in most_refused.iter().rev().take(12) {
        println!("  refused {count}: {why}");
    }
    for (what, texts) in &mut faults {
        texts.sort();
        println!("FAULT {what}: {}", texts.len());
        for (_, text) in texts.iter().take(env("SHOW", 2)).filter(|it| it.0 < 100_000) {
            println!("{text}\n");
        }
    }
    if let Ok(path) = std::env::var("DUMP") {
        let mut file = std::fs::File::create(path).unwrap();
        let mut lines = BTreeSet::new();
        for (oracle, identity, exact, _, symmetries) in &found {
            lines.insert(format!("{oracle}\t{identity}\t{exact}\t{symmetries}"));
        }
        for line in lines {
            writeln!(file, "{line}").unwrap();
        }
    }
    println!("faults: {:?}", faults.iter().map(|(what, texts)| (what, texts.len())).collect::<Vec<_>>());
}
