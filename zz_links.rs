//! Review of #2404: every place in which one part of a rule holds several
//! alike groups of variables. In each, the edges of a graph are written as the
//! groups. Regular graphs of 6 and 7 variables, which refining does not tell
//! apart, have one identity exactly where trying every renaming takes one to
//! the other.
//!   ROUNDS=60 /home/user/target-pr/release/zz_links
use std::collections::BTreeMap;

use dialog_query::rule::DeduceDescriptor;
use serde_json::{Value, json};

struct Random(u64);
impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % bound as u64) as usize
    }
    fn shuffle<T>(&mut self, items: &mut [T]) {
        for at in (1..items.len()).rev() {
            let other = self.below(at + 1);
            items.swap(at, other);
        }
    }
}

type Graph = Vec<(usize, usize)>;

fn permutations(count: usize) -> Vec<Vec<usize>> {
    let mut all: Vec<Vec<usize>> = vec![vec![]];
    for at in 0..count {
        all = all.iter().flat_map(|it| (0..=it.len()).map(move |place| {
            let mut it = it.clone();
            it.insert(place, at);
            it
        })).collect();
    }
    all
}

fn least(graph: &Graph, directed: bool, all: &[Vec<usize>]) -> Graph {
    all.iter().map(|to| {
        let mut moved: Graph = graph.iter().map(|&(a, b)| {
            let (a, b) = (to[a], to[b]);
            if directed || a <= b { (a, b) } else { (b, a) }
        }).collect();
        moved.sort();
        moved.dedup();
        moved
    }).min().unwrap()
}

/// A graph in which every variable has `degree` edges out and in.
fn regular(count: usize, degree: usize, random: &mut Random) -> Graph {
    loop {
        let mut graph = Graph::new();
        for _ in 0..degree {
            let mut to: Vec<usize> = (0..count).collect();
            random.shuffle(&mut to);
            graph.extend(to.into_iter().enumerate());
        }
        graph.sort();
        let before = graph.len();
        graph.dedup();
        if graph.len() == before && graph.iter().all(|(a, b)| a != b) {
            return graph;
        }
    }
}

const SITES: [(&str, bool); 27] = [
    ("reads", true), ("unless reads", true), ("equalities", false), ("writes", true), ("keyed writes", true),
    ("head tuples", true), ("head maps", true), ("head sets", false), ("head rests", true), ("head sets in tuples", false),
    ("head set in a set", true), ("head tuples with a set each", true), ("equality tuples", true), ("equality sets", false),
    ("unless equality tuples", true), ("head runs", true),
    ("fields pairs", true), ("fields keys", true), ("fields layers", true), ("fields maps", true), ("fields rests", true),
    ("fields pair in a layer", true), ("fields key as a pair", true), ("unless fields pairs", true), ("fields sets", false),
    ("fields of one concept each", true), ("retold layers", true),
];

fn v(name: &str) -> Value {
    json!({"?": {"name": name}})
}
fn read(name: &str, of: Value, is: Value) -> Value {
    json!({"assert": {"the": {"symbol:": name}, "cardinality": "many"}, "where": {"of": of, "is": is}})
}

fn written(site: &str, count: usize, graph: &Graph, random: &mut Random) -> Value {
    let mut names: Vec<String> = (0..count).map(|at| format!("a{at}")).collect();
    random.shuffle(&mut names);
    let mut graph = graph.clone();
    random.shuffle(&mut graph);
    let mut pairs: Vec<(Value, Value)> = graph.iter().map(|&(a, b)| (v(&names[a]), v(&names[b]))).collect();
    let blank = || json!({"?": {}});
    let many = |the: &str| json!({"the": the, "cardinality": "many"});
    let mut when: Vec<Value> = names.iter().map(|name| read("log/kept", blank(), v(name))).collect();
    when.push(read("log/v", v("this"), v("v")));
    let mut unless = Vec::new();
    let mut head = vec![json!({"attribute": many("out/x"), "of": v("this"), "is": v("v")})];
    let build = |members: Vec<Value>| json!({"match": {"members": members}});
    // The same edge written either way, where it has no direction.
    if SITES.iter().any(|it| it.0 == site && !it.1) {
        for pair in &mut pairs {
            if random.below(2) == 0 {
                std::mem::swap(&mut pair.0, &mut pair.1);
            }
        }
    }
    let concept = |of: Value, kind: &str, pairs: &[(Value, Value)], random: &mut Random| {
        let mut with = serde_json::Map::new();
        let mut bound = serde_json::Map::new();
        bound.insert("this".into(), of);
        let mut called: Vec<usize> = (10..10 + 2 * pairs.len()).collect();
        random.shuffle(&mut called);
        for (at, (a, b)) in pairs.iter().cloned().enumerate() {
            let (own, slot) = (format!("f{}", called[2 * at]), format!("f{}", called[2 * at + 1]));
            let mut descriptor = many("log/a");
            let layered = |descriptor: &mut Value| {
                descriptor["as"] = "entity:".into();
                descriptor["in"] = v(&slot);
            };
            let value = match kind {
                "pairs" => json!({"match": {"tuple": [a, b]}}),
                "maps" => json!({"match": {"map": [[{"text:": "x"}, a], [{"text:": "y"}, b]]}}),
                "rests" => json!({"match": {"tuple": [a], "...": b}}),
                "sets" => build(vec![a, b]),
                "keys" => {
                    descriptor = json!({"the": {"domain": "log.to", "keyed": "dictionary"}});
                    bound.insert(format!("{own}/key"), b);
                    a
                }
                "key as a pair" => {
                    descriptor = json!({"the": {"domain": "log.to", "keyed": "dictionary"}});
                    bound.insert(format!("{own}/key"), b);
                    json!({"match": {"tuple": [a, blank()]}})
                }
                "layers" => {
                    layered(&mut descriptor);
                    bound.insert(slot, b);
                    a
                }
                "pair in a layer" => {
                    descriptor["in"] = v(&slot);
                    bound.insert(slot, b);
                    json!({"match": {"tuple": [a, 1]}})
                }
                other => panic!("{other}"),
            };
            bound.insert(own.clone(), value);
            with.insert(own, descriptor);
        }
        json!({"assert": {"with": with}, "where": bound})
    };
    let each = |form: &dyn Fn(Value, Value) -> Value| pairs.iter().cloned().map(|(a, b)| form(a, b)).collect::<Vec<_>>();
    let mut is = None;
    match site {
        "reads" => when.extend(each(&|a, b| read("log/to", a, b))),
        "unless reads" => unless.extend(each(&|a, b| read("log/to", a, b))),
        "equalities" => unless.extend(each(&|a, b| json!({"assert": "==", "where": {"this": a, "is": b}}))),
        "writes" => head.extend(each(&|a, b| json!({"attribute": many("out/to"), "of": a, "is": b}))),
        "keyed writes" => head.extend(each(&|a, b| json!({"attribute": {"the": {"domain": "out.k", "keyed": "dictionary"}, "cardinality": "many"},
            "of": v("this"), "is": a, "key": b}))),
        "head tuples" => is = Some(build(each(&|a, b| json!({"tuple": [a, b]})))),
        "head maps" => is = Some(build(each(&|a, b| json!({"map": [[{"text:": "x"}, a], [{"text:": "y"}, b]]})))),
        "head sets" => is = Some(build(each(&|a, b| json!({"members": [a, b]})))),
        "head rests" => is = Some(build(each(&|a, b| json!({"tuple": [a], "...": b})))),
        "head sets in tuples" => is = Some(json!({"match": {"tuple": [1, {"members": each(&|a, b| json!({"tuple": [{"members": [a, b]}, 1]}))}]}})),
        "head set in a set" => is = Some(build(each(&|a, b| json!({"members": [a, {"tuple": [b]}]})))),
        "head tuples with a set each" => is = Some(build(each(&|a, b| json!({"tuple": [{"members": [a, {"tuple": [a]}]}, {"members": [b]}]})))),
        "head runs" => {
            let runs = each(&|a, b| json!({"tuple": [a, b]}));
            is = Some(json!({"match": {"members": [], "runs": runs}}));
        }
        "equality tuples" | "unless equality tuples" | "equality sets" => {
            let members = each(&|a, b| match site { "equality sets" => json!({"members": [a, b]}), _ => json!({"tuple": [a, b]}) });
            let equality = json!({"assert": "==", "where": {"this": v("v"), "is": build(members)}});
            match site { "unless equality tuples" => unless.push(equality), _ => when.push(equality) }
        }
        "unless fields pairs" => unless.push(concept(v("this"), "pairs", &pairs, random)),
        "fields of one concept each" => {
            // Two edges a premise, so that the premises are alike as well.
            for two in pairs.chunks(1) {
                let twice = [two[0].clone(), (two[0].1.clone(), two[0].0.clone())];
                when.push(concept(blank(), "pairs", &twice[..1], random));
            }
        }
        "retold layers" => when.extend(each(&|a, b| json!({"assert": {"the": {"symbol:": "log/to"}, "cardinality": "many"},
            "where": {"of": blank(), "is": a, "in": b}}))),
        _ => when.push(concept(v("this"), site.strip_prefix("fields ").unwrap(), &pairs, random)),
    }
    if let Some(is) = is {
        head = vec![json!({"attribute": many("out/x"), "of": v("this"), "is": is})];
    }
    random.shuffle(&mut when);
    random.shuffle(&mut unless);
    random.shuffle(&mut head);
    let mut rule = json!({"deduce": head, "when": when});
    if !unless.is_empty() {
        rule["unless"] = unless.into();
    }
    rule
}

fn compile(rule: &Value) -> Result<(String, String, Vec<u8>), String> {
    let read: DeduceDescriptor = serde_json::from_value(rule.clone()).map_err(|it| it.to_string())?;
    let rule = read.compile().map_err(|it| it.to_string())?;
    let back = dialog_query::DeductiveRule::decode(&rule.encode())?;
    Ok((rule.this().to_string(), back.this().to_string(), rule.exact_spelling().unwrap_or_default()))
}

fn main() {
    let rounds: usize = std::env::var("ROUNDS").ok().and_then(|it| it.parse().ok()).unwrap_or(40);
    let workers: Vec<_> = SITES.into_iter().enumerate().map(|(number, (site, directed))| std::thread::spawn(move || {
        let mut random = Random(number as u64);
        let all: BTreeMap<usize, Vec<Vec<usize>>> = [6, 7].map(|count| (count, permutations(count))).into();
        let mut by_form: BTreeMap<(usize, Graph), (String, Value)> = BTreeMap::new();
        let mut by_name: BTreeMap<String, ((usize, Graph), Value)> = BTreeMap::new();
        let (mut split, mut merged, mut refused, mut back, mut exact) = (0, 0, 0, 0, 0);
        let mut show = String::new();
        for round in 0..rounds {
            let count = 6 + round % 2;
            let graph = regular(count, 1 + random.below(2), &mut random);
            let form = (count, least(&graph, directed, &all[&count]));
            let mut spelt = None;
            for _ in 0..4 {
                let rule = written(site, count, &graph, &mut random);
                let (name, read, spelling) = match compile(&rule) {
                    Ok(it) => it,
                    Err(error) => {
                        refused += 1;
                        if show.is_empty() {
                            show = format!("{}\n", error.chars().take(300).collect::<String>());
                        }
                        continue;
                    }
                };
                back += usize::from(read != name);
                exact += usize::from(*spelt.get_or_insert_with(|| spelling.clone()) != spelling);
                let known = by_form.entry(form.clone()).or_insert_with(|| (name.clone(), rule.clone()));
                if known.0 != name {
                    split += 1;
                    if split == 1 { show += &format!("SPLIT\n{}\n{rule}\n", known.1); }
                }
                let known = by_name.entry(name).or_insert_with(|| (form.clone(), rule.clone()));
                if known.0 != form {
                    merged += 1;
                    if merged == 1 { show += &format!("MERGED {:?} {form:?}\n{}\n{rule}\n", known.0, known.1); }
                }
            }
        }
        println!("{site}: {} graphs, {} identities, split {split}, merged {merged}, exact split {exact}, body another {back}, refused {refused}\n{}",
            by_form.len(), by_name.len(), show.chars().take(2500).collect::<String>());
    })).collect();
    for worker in workers {
        worker.join().unwrap();
    }
}
