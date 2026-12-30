# Rule bodies captured from 0.5.0

`v0.5.0-rule-forms.json` holds one rule or effect for each form 0.5.0 can
store: what an attribute names and how it picks, in every place one stands,
every type and constant, every type a variable can be given, and every
formula, constraint and resolver. Of each it has:

- `form`: which it is;
- `rule`: the rule as this release spells it, which for a head over a keyed
  collection under a pick is without the pick (set by hand after the capture);
- `head`: the entity 0.5.0 gave the concept the rule concludes;
- `body`: the bytes 0.5.0 stores for the rule, in hex.

0.5.0 stores no rule that folds: it refuses one when it compiles.

The program below wrote it. Put it at `rust/dialog-query/examples/capture.rs`
of a checkout of `v0.5.0`, and run
`cargo run -p dialog-query --example capture -- v0.5.0-rule-forms.json`. It
prints the forms that 0.5.0 refuses.

```rust
use dialog_query::Proposition;
use dialog_query::rule::{DeductiveRuleDescriptor, InductiveRuleDescriptor};
use serde_json::{Map, Value as Json, json};
fn var(n: &str) -> Json {
    json!({"?": {"name": n}})
}
fn concept(field: Json) -> Json {
    json!({"with": {"v": field}})
}
fn read(field: Json, name: &str) -> Json {
    json!({"assert": concept(field), "where": {"this": var("this"), "v": var(name)}})
}
fn from(the: &str, name: &str) -> Json {
    read(json!({"the": the}), name)
}
struct Out {
    rows: Vec<Json>,
    refused: usize,
}
impl Out {
    fn put(&mut self, name: String, rule: Json) -> bool {
        self.both(name, rule.clone(), rule)
    }
    fn both(&mut self, name: String, rule: Json, today: Json) -> bool {
        let rule_ = rule.clone();
        let made = std::panic::catch_unwind(move || {
            let rule = rule_;
            if rule.get("deduce").is_some() {
                serde_json::from_value::<DeductiveRuleDescriptor>(rule.clone())
                    .map_err(|e| e.to_string())
                    .and_then(|r| r.compile().map_err(|e| e.to_string()))
                    .map(|r| {
                        (
                            r.this().to_string(),
                            r.encode(),
                            r.conclusion().this().to_string(),
                        )
                    })
            } else {
                serde_json::from_value::<InductiveRuleDescriptor>(rule.clone())
                    .map_err(|e| e.to_string())
                    .and_then(|r| r.compile().map_err(|e| e.to_string()))
                    .map(|r| {
                        (
                            r.this().to_string(),
                            r.encode(),
                            r.conclusion().this().to_string(),
                        )
                    })
            }
        })
        .unwrap_or(Err("PANIC".into()));
        match made {
            Ok((this, body, head)) => {
                let hex: String = body.iter().map(|b| format!("{b:02x}")).collect();
                self.rows
                    .push(json!({"form": name, "rule": today, "head": head, "body": hex}));
                true
            }
            Err(e) => {
                self.refused += 1;
                eprintln!(
                    "REFUSED {name}: {}",
                    e.chars().take(170).collect::<String>()
                );
                false
            }
        }
    }
}
/// The operands a premise named `name` takes, found by what it says is missing.
fn operands(name: &str) -> Vec<String> {
    let known: &[&str] = match name {
        "==" => &["this", "is"],
        "coalesce" => &["source", "fallback", "is"],
        "starts-with" => &["of", "prefix"],
        "<" | "<=" | ">" | ">=" => &["of", "with"],
        "tree/node" => &["of", "kind"],
        "tree/span" => &["of", "node"],
        "tree/entry" => &["of", "key"],
        "tree/block" => &["of", "bytes"],
        "tree/value" => &["of", "bytes"],
        _ => &[],
    };
    if !known.is_empty() {
        return known.iter().map(|k| k.to_string()).collect();
    }
    let mut found: Vec<String> = vec![];
    loop {
        let mut terms = Map::new();
        for f in &found {
            terms.insert(f.clone(), var(f));
        }
        match serde_json::from_value::<Proposition>(json!({"assert": name, "where": terms})) {
            Ok(_) => return found,
            Err(e) => {
                let e = e.to_string();
                let Some(f) = e.split('`').nth(1) else {
                    eprintln!("?? {name} {e}");
                    return found;
                };
                if found.iter().any(|it| it == f) || !e.contains("missing") {
                    eprintln!("?? {name} {e}");
                    return found;
                }
                found.push(f.to_string());
            }
        }
    }
}
fn main() {
    let mut out = Out {
        rows: vec![],
        refused: 0,
    };

    // Attributes, by what they name, how they pick, and where they stand.
    let named = [
        ("relation", json!("x/a")),
        (
            "dictionary",
            json!({"domain": "k.d", "keyed": "dictionary"}),
        ),
        ("sequence", json!({"domain": "k.d", "keyed": "sequence"})),
        ("listed relation", json!(["x/a"])),
        ("chain", json!(["x/a", "x/b"])),
        (
            "chain with a collection",
            json!(["x/a", {"domain": "k.d", "keyed": "dictionary"}]),
        ),
        (
            "chain of collections",
            json!([{"domain": "k.d", "keyed": "dictionary"}, {"domain": "k.e", "keyed": "dictionary"}]),
        ),
    ];
    // Each as 0.5.0 spells it, and where that differs as this release does.
    let text = |more: Json| {
        let mut it = more;
        it["as"] = json!("text:");
        it
    };
    let pair = |more: Json| {
        let mut it = more;
        it["as"] = json!(["b", "a"]);
        it
    };
    let picks = [
        ("one", text(json!({"cardinality": "one"})), None),
        ("many", text(json!({"cardinality": "many"})), None),
        ("no pick", text(json!({})), None),
        ("untyped", json!({}), None),
        ("untyped many", json!({"cardinality": "many"}), None),
        ("last", text(json!({"pick": "last"})), Some(text(json!({})))),
        (
            "all",
            text(json!({"pick": "all"})),
            Some(text(json!({"cardinality": "many"}))),
        ),
        ("max", text(json!({"pick": "max"})), None),
        ("min", text(json!({"pick": "min"})), None),
        ("top", pair(json!({"pick": "top"})), None),
        (
            "listed",
            pair(json!({})),
            Some(pair(json!({"pick": "top"}))),
        ),
        (
            "listed last",
            pair(json!({"pick": "last"})),
            Some(pair(json!({}))),
        ),
        (
            "listed all",
            pair(json!({"pick": "all"})),
            Some(pair(json!({"cardinality": "many"}))),
        ),
        ("listed max", pair(json!({"pick": "max"})), None),
        ("in a layer", text(json!({"in": "memory:one"})), None),
        (
            "in a layer, many",
            text(json!({"in": "memory:one", "cardinality": "many"})),
            None,
        ),
        ("in any layer", text(json!({"in": var("l")})), None),
        (
            "in any layer, many",
            text(json!({"in": var("l"), "cardinality": "many"})),
            None,
        ),
        ("optional", text(json!({"optional": true})), None),
        (
            "optional many",
            text(json!({"optional": true, "cardinality": "many"})),
            None,
        ),
        (
            "described",
            text(json!({"description": "said", "cardinality": "many"})),
            None,
        ),
        (
            "selected",
            text(json!({"select": "all"})),
            Some(text(json!({"cardinality": "many"}))),
        ),
        ("float:32", json!({"as": "float:32"}), None),
        (
            "float:64, many",
            json!({"as": "float:64", "cardinality": "many"}),
            None,
        ),
    ];
    for (what, the) in &named {
        for (how, options, today) in &picks {
            let chain = what.starts_with("chain") || *what == "listed relation";
            if chain && !["no pick", "listed"].contains(how) {
                continue;
            }
            let made = |options: &Json, the: &Json| {
                let mut field = options.clone();
                field["the"] = the.clone();
                let collection = the.is_object() || *what == "chain of collections";
                let mut when = vec![from("x/v", "v")];
                if collection {
                    when.push(json!({"assert": concept(json!({"the": "x/k", "as": "text:"})), "where": {"this": var("this"), "v": var("v/key")}}));
                }
                let terms = if collection {
                    json!({"this": var("this"), "v": {"the": var("k"), "is": var("v")}})
                } else {
                    json!({"this": var("this"), "v": var("v")})
                };
                let premise = json!({"assert": concept(field.clone()), "where": terms});
                let optional = how.starts_with("optional");
                if how.starts_with("in any layer") {
                    when.push(json!({"assert": concept(json!({"the": "x/l", "as": "entity:"})), "where": {"this": var("this"), "v": var("l")}}));
                }
                let head = if optional {
                    when[0] = json!({"assert": {"with": {"w": {"the": "x/w"}, "v": {"the": "x/v", "optional": true}}}, "where": {"this": var("this"), "w": var("w"), "v": var("v")}});
                    json!({"with": {"w": {"the": "x/w2"}, "v": field}})
                } else {
                    concept(field.clone())
                };
                let to = concept(json!({"the": "x/to"}));
                let mut made = vec![
                    ("concluded", json!({"deduce": head, "when": when})),
                    ("asserted", json!({"assert!": head, "when": when})),
                    ("retracted", json!({"retract!": head, "when": when})),
                ];
                if optional {
                    made.push(("read", json!({"deduce": {"with": {"w": {"the": "x/w"}, "v": {"the": "x/to", "optional": true}}}, "when": [{"assert": {"with": {"w": {"the": "x/w"}, "v": field}}, "where": {"this": var("this"), "w": var("w"), "v": var("v")}}]})));
                    return made;
                }
                made.push(("read", json!({"deduce": to, "when": [premise]})));
                made.push((
                    "read by an effect",
                    json!({"assert!": to, "when": [premise]}),
                ));
                let bound = if collection {
                    vec![from("x/v", "v"), from("x/k", "k")]
                } else {
                    vec![from("x/v", "v")]
                };
                made.push((
                    "under unless",
                    json!({"deduce": to, "when": bound, "unless": [premise]}),
                ));
                made
            };
            let one = if *what == "listed relation" {
                json!("x/a")
            } else {
                the.clone()
            };
            let now = made(today.as_ref().unwrap_or(options), &one);
            for ((place, rule), (_, now)) in made(options, the).into_iter().zip(now) {
                out.both(format!("{what}, {how}, {place}"), rule, now);
            }
        }
    }
    // A collection's entry named by its key, and read with no key.
    for (card, field) in [
        (
            "one",
            json!({"the": {"domain": "k.d", "keyed": "dictionary"}}),
        ),
        (
            "many",
            json!({"the": {"domain": "k.d", "keyed": "dictionary"}, "cardinality": "many"}),
        ),
    ] {
        for (what, v) in [
            ("at a key", json!({"the": "c", "is": var("v")})),
            (
                "at a symbol",
                json!({"the": {"symbol:": "k.d/c"}, "is": var("v")}),
            ),
            ("at no key", var("v")),
            ("by key alone", json!({"the": var("v")})),
        ] {
            out.put(format!("dictionary, {card}, {what}"), json!({"deduce": concept(json!({"the": "x/to"})), "when": [{"assert": concept(field.clone()), "where": {"this": var("this"), "v": v}}]}));
        }
        out.put(format!("dictionary, {card}, concluded at a key"), json!({"deduce": concept(field.clone()), "when": [from("x/v", "v"), {"assert": "==", "where": {"this": var("v/key"), "is": "c"}}]}));
    }
    // Types of an attribute, and constants.
    for kind in [
        "bytes:",
        "entity:",
        "boolean:",
        "text:",
        "natural:",
        "integer:",
        "float:",
        "record:",
        "symbol:",
        "number:",
        "natural:8",
        "natural:16",
        "natural:32",
        "natural:64",
        "natural:128",
        "integer:8",
        "integer:16",
        "integer:32",
        "integer:64",
        "integer:128",
        "float:32",
        "float:64",
    ] {
        for card in ["one", "many"] {
            let f = |the: &str| json!({"the": the, "as": kind, "cardinality": card});
            out.put(
                format!("as {kind}, {card}"),
                json!({"deduce": concept(f("x/to")), "when": [read(f("x/a"), "v")]}),
            );
        }
    }
    let constants = [
        ("bytes", json!({"bytes:": [1, 2]})),
        ("entity", json!({"entity:": "id:a"})),
        ("boolean", json!({"boolean:": true})),
        ("text", json!({"text:": "a"})),
        ("text like a uri", json!({"text:": "foo:"})),
        ("natural", json!({"natural:": 3})),
        ("integer", json!({"integer:": -3})),
        ("integer like a natural", json!({"integer:": 3})),
        ("float", json!({"float:": 1.5})),
        ("whole float", json!({"float:": 2.0})),
        ("symbol", json!({"symbol:": "a/b"})),
        ("record", json!({"record:": [161, 97, 97, 1]})),
        ("natural:8", json!({"natural:8": 3})),
        ("float:32", json!({"float:32": 1.5})),
    ];
    for (what, value) in &constants {
        out.put(format!("constant {what}, in a concept"), json!({"deduce": concept(json!({"the": "x/to"})), "when": [from("x/v", "v"), {"assert": concept(json!({"the": "x/a"})), "where": {"this": var("this"), "v": value}}]}));
        out.put(format!("constant {what}, equated"), json!({"deduce": concept(json!({"the": "x/to"})), "when": [from("x/w", "w"), {"assert": "==", "where": {"this": var("v"), "is": value}}]}));
        let listed = |field: Json| json!({"deduce": concept(json!({"the": "x/to"})), "when": [read(field, "v")]});
        out.both(
            format!("listed {what}"),
            listed(json!({"the": "x/a", "as": [value]})),
            listed(json!({"the": "x/a", "as": [value], "pick": "top"})),
        );
    }
    // Types of a variable.
    for (what, kind) in [
        ("one", json!({"type": {"text": {}}})),
        (
            "several",
            json!({"type": {"text": {}, "uint": {}, "int": {}, "float": {}}}),
        ),
        ("maybe", json!({"type": {"text": {}, "option": {}}})),
        (
            "domain",
            json!({"type": {"symbol": {}}, "domain": {"is": "k.d"}}),
        ),
        ("prefix", json!({"type": {"text": {}}, "starts-with": "ab"})),
        (
            "name position",
            json!({"type": {"symbol": {}}, "domain": {"is": "k.d"}, "name": {"case": "position"}}),
        ),
        (
            "name symbol",
            json!({"type": {"symbol": {}}, "domain": {"is": "k.d"}, "name": {"case": "symbol"}}),
        ),
        (
            "view",
            json!({"type": {"uint": {}}, "views": ["natural:8"]}),
        ),
        (
            "conforming",
            json!({"type": {"entity": {}}, "as": [{"concept:abc": {}}]}),
        ),
        ("at least", json!({"type": {"uint": {}}, ">=": 3})),
        ("between", json!({"type": {"uint": {}}, ">": 3, "<": 9})),
        ("at most text", json!({"type": {"text": {}}, "<=": "m"})),
        ("legacy", json!({"primitive": {"bits": 8}})),
    ] {
        let kind = if what == "legacy" {
            kind
        } else {
            serde_json::to_value(dialog_query::type_system::wire::decode(&kind).expect(what))
                .unwrap()
        };
        let typed = json!({"?": {"name": "v", "type": kind}});
        out.put(format!("variable typed {what}"), json!({"deduce": concept(json!({"the": "x/to"})), "when": [{"assert": concept(json!({"the": "x/a"})), "where": {"this": var("this"), "v": typed}}]}));
        out.put(format!("type test, {what}"), json!({"deduce": concept(json!({"the": "x/to"})), "when": [from("x/a", "v"), {"assert": "type", "where": {"of": var("v"), "is": kind}}]}));
    }
    out.put("variable without a name".into(), json!({"deduce": concept(json!({"the": "x/to"})), "when": [from("x/a", "v"), {"assert": concept(json!({"the": "x/b"})), "where": {"this": var("this"), "v": {"?": {}}}}]}));
    out.put("a field left unsaid".into(), json!({"deduce": concept(json!({"the": "x/to"})), "when": [from("x/a", "v"), {"assert": concept(json!({"the": "x/b"})), "where": {"this": var("this")}}]}));
    out.put("a rule with a description".into(), json!({"description": "said", "deduce": {"description": "said", "with": {"v": {"the": "x/to"}}}, "when": [from("x/a", "v")]}));
    out.put("a concept of several fields".into(), json!({"deduce": {"with": {"v": {"the": "x/to"}, "w": {"the": "x/too", "cardinality": "many"}}}, "when": [{"assert": {"with": {"v": {"the": "x/a"}, "w": {"the": "x/b", "cardinality": "many"}}}, "where": {"this": var("this"), "v": var("v"), "w": var("w")}}]}));
    for (what, target) in [
        ("one", json!({"with": {"n": {"the": "y/n"}}})),
        (
            "many",
            json!({"with": {"n": {"the": "y/n", "cardinality": "many"}}}),
        ),
        (
            "dictionary",
            json!({"with": {"n": {"the": {"domain": "k.d", "keyed": "dictionary"}, "cardinality": "many"}}}),
        ),
    ] {
        for card in ["one", "many"] {
            let field =
                json!({"the": "x/a", "as": "entity:", "cardinality": card, "conforms": target});
            out.put(format!("{card} conforming to {what}, read"), json!({"deduce": concept(json!({"the": "x/to"})), "when": [read(field.clone(), "v")]}));
            out.put(format!("{card} conforming to {what}, concluded"), json!({"deduce": concept(field), "when": [read(json!({"the": "x/b", "as": "entity:"}), "v")]}));
        }
    }
    out.put("a head bound by another entity".into(), json!({"deduce": concept(json!({"the": "x/to"})), "when": [{"assert": concept(json!({"the": "x/a", "as": "entity:"})), "where": {"this": var("v"), "v": var("this")}}]}));
    // Formulas, constraints and resolvers.
    for name in [
        "==",
        "coalesce",
        "starts-with",
        "<",
        "<=",
        ">",
        ">=",
        "math/sum",
        "math/difference",
        "math/product",
        "math/quotient",
        "math/modulo",
        "math/floor",
        "math/round",
        "math/truncate",
        "text/concatenate",
        "text/length",
        "text/upper-case",
        "text/lower-case",
        "text/like",
        "boolean/and",
        "boolean/or",
        "boolean/not",
        "text/from",
        "unsigned-integer/parse",
        "signed-integer/parse",
        "float/parse",
        "dialog/revision",
        "dialog/revision-parent",
        "dialog/revision-slot",
        "dialog/key-part",
        "dialog/separator-part",
        "dialog/position",
        "dialog/position-parts",
        "dialog/attribute-parts",
        "tree/node",
        "tree/span",
        "tree/entry",
        "tree/block",
        "tree/value",
    ] {
        let takes = operands(name);
        let mut made = false;
        for bound in takes.iter().rev().chain([&"none".to_string()]) {
            let mut terms = Map::new();
            let mut when = vec![];
            for f in &takes {
                let as_ = if f == bound {
                    "v".to_string()
                } else {
                    format!("p-{f}")
                };
                terms.insert(f.clone(), var(&as_));
            }
            let inputs: Vec<&String> = takes.iter().filter(|f| *f != bound).collect();
            let premise = json!({"assert": name, "where": terms});
            for f in &inputs {
                when.push(from(&format!("x/{f}"), &format!("p-{f}")));
            }
            if bound == "none" {
                when.push(from("x/v", "v"));
            }
            when.push(premise);
            let was = out.refused;
            if out.put(
                format!("{name}, {bound} concluded"),
                json!({"deduce": concept(json!({"the": "x/to"})), "when": when}),
            ) {
                made = true;
            }
            let _ = was;
        }
        if !made {
            eprintln!("NONE {name} {takes:?}");
        }
    }
    std::fs::write(
        std::env::args().nth(1).unwrap(),
        format!(
            "[\n{}\n]\n",
            out.rows
                .iter()
                .map(|row| row.to_string())
                .collect::<Vec<_>>()
                .join(",\n")
        ),
    )
    .unwrap();
    println!("{} rows, {} refused", out.rows.len(), out.refused);
}
```
