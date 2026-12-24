//! Rules built for the constructs the harvested corpus does not hold:
//! one rule for every formula a rule can hold, every resolver a rule
//! can hold and every constraint, each given to the engine as a body
//! and taken back as the engine encodes it.

use anyhow::Result;
use dialog_query::FormulaQuery;
use serde_json::{Map, Value as Json, json};

/// The constraints a rule can hold (`Constraint::NAMES`, which is not
/// public).
pub const CONSTRAINTS: [&str; 8] = [
    "==",
    "coalesce",
    "type",
    "starts-with",
    "<",
    "<=",
    ">",
    ">=",
];

/// The resolvers a rule can hold. `syntax/analyze` is declared beside
/// them and "no rule may hold it" (`resolver.rs`).
pub const RESOLVERS: [&str; 5] = [
    "tree/node",
    "tree/span",
    "tree/entry",
    "tree/block",
    "tree/value",
];

/// The formulas a rule can hold, by the engine's own list.
/// `syntax/read` and `syntax/expand` are not in it: "no rule may hold
/// it" (`formula/query.rs`).
pub fn formulas() -> Vec<String> {
    let mut names: Vec<String> = FormulaQuery::registered()
        .into_iter()
        .map(|(name, _)| name.to_string())
        .collect();
    names.sort();
    names
}

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(relation: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": relation }, "cardinality": "one" },
        "where": { "of": variable(of), "is": variable(is) }
    })
}

fn rule(is: &str, when: Vec<Json>) -> Json {
    json!({ "format": 6, "rule": {
        "deduce": [{ "attribute": { "the": "spike/out" }, "of": variable("x"), "is": variable(is) }],
        "when": when
    }})
}

fn bytes(body: &Json) -> Result<Vec<u8>> {
    let ipld: ipld_core::ipld::Ipld = serde_json::from_value(body.clone())?;
    Ok(serde_ipld_dagcbor::to_vec(&ipld)?)
}

/// One rule a formula: every cell a variable a read of its own binds.
fn formula(name: &str, cells: &[String]) -> Json {
    let domain = format!("spike.{}", name.replace('/', "."));
    let mut when = Vec::new();
    let mut given = Map::new();
    for cell in cells {
        // A decimal formula's places and rounding are constants.
        if name.starts_with("decimal/") && cell == "places" {
            given.insert(cell.clone(), json!({ "natural:": 2 }));
            continue;
        }
        if name.starts_with("decimal/") && cell == "round" {
            given.insert(cell.clone(), json!({ "text:": "nearest" }));
            continue;
        }
        when.push(read(&format!("{domain}/{cell}"), "x", cell));
        given.insert(cell.clone(), variable(cell));
    }
    when.push(json!({ "assert": name, "where": given }));
    let written = cells
        .iter()
        .find(|cell| *cell != "places" && *cell != "round")
        .unwrap_or(&cells[0]);
    rule(written, when)
}

/// One rule a resolver: the node an entity a read gives, one slot read.
fn resolver(name: &str, slot: &str) -> Json {
    rule(
        "slot",
        vec![
            read("spike/node", "x", "node"),
            json!({ "assert": name, "where": { "of": variable("node"), slot: variable("slot") } }),
        ],
    )
}

fn constraint(name: &str, given: Json) -> Json {
    rule(
        "a",
        vec![
            read("spike/a", "x", "a"),
            read("spike/b", "x", "b"),
            json!({ "assert": name, "where": given }),
        ],
    )
}

/// Every built rule, by the construct it is for, as the body given to
/// the engine.
pub fn built() -> Result<Vec<(String, Vec<u8>)>> {
    let mut rules = Vec::new();
    for (name, schema) in FormulaQuery::registered() {
        let mut cells: Vec<String> = schema.iter().map(|(cell, _)| cell.clone()).collect();
        cells.sort();
        rules.push((name.to_string(), bytes(&formula(name, &cells))?));
    }
    for (name, slot) in [
        ("tree/node", "kind"),
        ("tree/span", "at"),
        ("tree/entry", "key"),
        ("tree/block", "bytes"),
        ("tree/value", "size"),
    ] {
        rules.push((name.to_string(), bytes(&resolver(name, slot))?));
    }
    let (a, b) = (variable("a"), variable("b"));
    for (name, given) in [
        ("==", json!({ "this": a, "is": b })),
        ("<", json!({ "of": a, "with": b })),
        ("<=", json!({ "of": a, "with": b })),
        (">", json!({ "of": a, "with": b })),
        (">=", json!({ "of": a, "with": b })),
        (
            "starts-with",
            json!({ "of": a, "prefix": { "text:": "ab" } }),
        ),
        (
            "coalesce",
            json!({ "source": a, "fallback": b, "is": variable("c") }),
        ),
        ("type", json!({ "of": a, "is": { "type": { "text": {} } } })),
    ] {
        rules.push((name.to_string(), bytes(&constraint(name, given))?));
    }
    Ok(rules)
}
