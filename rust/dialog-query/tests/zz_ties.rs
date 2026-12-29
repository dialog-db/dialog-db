//! Random rules of two or three writes: one that is taken makes each head (#2456).
#![cfg(not(target_arch = "wasm32"))]
use dialog_query::DeduceDescriptor;
use serde_json::{Value as Json, from_value, json};

struct Random(u64);
impl Random {
    fn next(&mut self, of: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0.wrapping_mul(0x2545F4914F6CDD1D) >> 33) as usize % of
    }
    fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.next(of.len())]
    }
    fn one_in(&mut self, of: usize) -> bool {
        self.next(of) == 0
    }
}

const KINDS: [&str; 7] = [
    "text:",
    "text:",
    "natural:",
    "integer:",
    "decimal:2",
    "entity:",
    "boolean:",
];
const NAMES: [&str; 4] = ["a", "b", "c", "d"];

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn rule(random: &mut Random) -> Json {
    let mut when = Vec::new();
    let mut unless = Vec::new();
    let keyed = |domain: &str| json!({ "domain": domain, "keyed": "dictionary" });
    let mut bound: Vec<&str> = Vec::new();
    for at in 0..1 + random.next(3) {
        let of = *random.pick(&["s", "s", "t", "a"]);
        let is = *random.pick(&NAMES);
        bound.extend([of, is]);
        if random.one_in(2) {
            let mut field = json!({ "cardinality": if random.one_in(2) { "one" } else { "many" } });
            if random.one_in(3) {
                field["as"] = json!(random.pick(&KINDS));
            }
            let keys = random.one_in(3);
            field["the"] = if keys {
                keyed(&format!("doc.k{at}"))
            } else {
                json!(format!("doc/r{at}"))
            };
            if !keys && random.one_in(4) {
                field["optional"] = json!(true);
            }
            let mut read = json!({ "this": var(of), "x": var(is) });
            if keys {
                let key = *random.pick(&NAMES);
                bound.push(key);
                read["x/key"] = var(key);
            }
            let mut with = json!({ "x": field });
            if with["x"]["optional"] == json!(true) {
                with["y"] = json!({ "the": format!("doc/y{at}"), "cardinality": "many" });
                read["y"] = var("y");
                bound.push("y");
            }
            when.push(json!({ "assert": { "with": with }, "where": read }));
        } else {
            let mut read = json!({ "of": var(of), "is": var(is) });
            let mut assert =
                json!({ "cardinality": if random.one_in(2) { "one" } else { "many" } });
            if random.one_in(2) {
                assert["the"] = keyed(&format!("doc.k{at}"));
                let key = *random.pick(&NAMES);
                bound.push(key);
                read["key"] = var(key);
            } else {
                assert["the"] = json!({ "symbol:": format!("doc/r{at}") });
            }
            when.push(json!({ "assert": assert, "where": read }));
        }
    }
    for _ in 0..random.next(4) {
        let this = *random.pick(&bound);
        let is = if random.one_in(2) {
            *random.pick(&bound)
        } else {
            *random.pick(&NAMES)
        };
        bound.push(is);
        let (one, other) = (var(this), var(is));
        let tie =
            |this: Json, is: Json| json!({ "assert": "==", "where": { "this": this, "is": is } });
        match random.next(10) {
            0..=3 => when.push(tie(one, other)),
            4 => when.push(tie(one, random.pick(&[json!(1), json!("x"), json!(-4), json!(true)]).clone())),
            5 => when.push(json!({ "assert": "coalesce", "where": {
                "source": one, "fallback": other, "is": var(random.pick(&NAMES)) } })),
            6 => when.push(json!({ "assert": "math/sum", "where": {
                "of": one, "with": other, "is": var(random.pick(&NAMES)) } })),
            7 => unless.push(tie(one, other)),
            8 => unless.push(json!({
                "assert": { "with": { "x": { "the": "doc/u", "cardinality": "many", "as": random.pick(&KINDS) } } },
                "where": { "this": one, "x": other } })),
            _ => when.push(json!({ "assert": "type", "where": { "of": one,
                "is": { "type": { *random.pick(&["text", "int", "entity"]): {} } } } })),
        }
    }
    let writes = 2 + random.next(2);
    let deduce: Vec<Json> = (0..writes).map(|at| {
        let the = match random.one_in(2) {
            true => keyed(&format!("out.k{at}")),
            false => json!(format!("out/f{at}")),
        };
        let mut write = json!({ "attribute": { "the": the, "cardinality": "many" },
            "of": var(if random.one_in(4) { *random.pick(&bound) } else { "s" }), "is": var(random.pick(&bound)) });
        if random.one_in(8) {
            write["is"] = random.pick(&[json!(1), json!("x")]).clone();
        }
        if random.one_in(2) {
            write["attribute"]["as"] = json!(random.pick(&KINDS));
        }
        if the.is_object() {
            write["key"] = var(random.pick(&bound));
        }
        write
    }).collect();
    when.push(json!({ "assert": { "the": { "symbol:": "doc/s" }, "cardinality": "many" }, "where": { "of": var("s"), "is": var("t") } }));
    let mut rule = json!({ "deduce": deduce, "when": when });
    if !unless.is_empty() {
        rule["unless"] = json!(unless);
    }
    rule
}

/// Whether `body` is taken and a head of it cannot be made.
fn breaks(body: &Json) -> bool {
    from_value::<DeduceDescriptor>(body.clone())
        .ok()
        .and_then(|rule| rule.compile().ok())
        .is_some_and(|rule| rule.heads().is_err())
}

/// `body` less every write and premise it breaks without.
fn shrunk(mut body: Json) -> Json {
    'again: loop {
        for part in ["deduce", "when", "unless"] {
            for at in 0..body[part].as_array().map_or(0, Vec::len) {
                let mut less = body.clone();
                less[part].as_array_mut().unwrap().remove(at);
                if breaks(&less) {
                    body = less;
                    continue 'again;
                }
            }
        }
        return body;
    }
}

/// `body` in short: `?a` for a variable, and what each write and premise says.
fn short(body: &Json) -> String {
    body.to_string()
        .replace("{\"?\":{\"name\":\"", "?")
        .replace("\"}}", "")
        .replace('"', "")
}

#[test]
fn it_makes_every_head_of_what_it_takes() {
    let seeds: u64 = std::env::var("SEEDS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(1000);
    let (mut taken, mut broken, mut misread) = (0, 0, 0);
    let mut why = std::collections::BTreeMap::<String, usize>::new();
    let mut list = String::new();
    for seed in 1..=seeds {
        let mut random = Random(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
        let body = rule(&mut random);
        let parsed = match from_value::<DeduceDescriptor>(body.clone()) {
            Ok(parsed) => parsed,
            Err(error) => {
                misread += 1;
                *why.entry(format!("PARSE {error}").chars().take(60).collect())
                    .or_default() += 1;
                continue;
            }
        };
        match parsed.compile() {
            Ok(rule) => {
                taken += 1;
                let bad = rule.heads().err();
                if let Some(error) = &bad {
                    broken += 1;
                    let small = shrunk(body.clone());
                    if broken < 15 {
                        println!("BROKEN {seed} {error}\n  {}", short(&small));
                    }
                }
                list += &format!("{seed} {}\n", if bad.is_some() { "broken" } else { "ok" });
            }
            Err(error) => {
                let name = format!("{error:?}");
                *why.entry(name.split([' ', '{', '(']).next().unwrap_or("").into())
                    .or_default() += 1;
            }
        }
    }
    println!("{seeds} seeds: {taken} taken, {broken} broken, {misread} not parsed\n{why:#?}");
    if let Ok(out) = std::env::var("LIST") {
        std::fs::write(out, list).unwrap();
    }
}

/// The smallest rule found, each of its writes alone, and both.
#[test]
fn it_says_what_each_write_is_alone() {
    let read = json!({ "assert": { "the": { "symbol:": "doc/s" }, "cardinality": "many" },
        "where": { "of": var("s"), "is": var("t") } });
    for constant in [json!(true), json!(1), json!("x")] {
        let tie = json!({ "assert": "==", "where": { "this": var("d"), "is": constant } });
        let text = json!({ "attribute": { "the": "out/f", "as": "text:", "cardinality": "many" },
            "of": var("s"), "is": var("d") });
        let entry = json!({ "attribute": { "the": { "domain": "out.k", "keyed": "dictionary" }, "cardinality": "many" },
            "of": var("s"), "key": var("d"), "is": var("t") });
        for deduce in [
            vec![&text],
            vec![&entry],
            vec![&text, &entry],
            vec![&entry, &text],
        ] {
            let rule: DeduceDescriptor =
                from_value(json!({ "deduce": deduce, "when": [read, tie] })).unwrap();
            match rule.compile() {
                Ok(rule) => println!(
                    "ALONE {constant} {} writes: taken, heads {:?}",
                    deduce.len(),
                    rule.heads()
                        .map(|heads| heads.len())
                        .map_err(|error| error.to_string())
                ),
                Err(error) => println!("ALONE {constant} {} writes: refused {error}", deduce.len()),
            }
        }
    }
}

/// The rules a tonk space of dialog 0.5.0 holds.
#[test]
fn it_reads_stored_rules() {
    let Ok(stored) = std::env::var("STORED") else {
        return;
    };
    for line in std::fs::read_to_string(stored).unwrap().lines() {
        let (name, hex) = line.split_once('\t').unwrap();
        let bytes: Vec<u8> = (0..hex.len() / 2)
            .map(|at| u8::from_str_radix(&hex[2 * at..2 * at + 2], 16).unwrap())
            .collect();
        let said = match dialog_query::DeductiveRule::decode(&bytes) {
            Ok(rule) => format!(
                "deductive, heads {:?}",
                rule.heads()
                    .map(|heads| heads.len())
                    .map_err(|error| error.to_string())
            ),
            Err(error) => match dialog_query::InductiveRule::decode(&bytes) {
                Ok(_) => "inductive".into(),
                Err(other) => format!("NOT READ {error} | {other}"),
            },
        };
        println!("STORED {name} {said}");
    }
}
