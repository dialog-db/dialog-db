//! What the labelling reads of a premise ([`premise_atom`]) says of it what its
//! spelling says, no less and no more.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use serde_json::{Value, json};

use std::slice::from_ref;

use super::*;

type Slots = Vec<(String, String)>;

/// A premise as it is read, and as it is spelled.
type Read = (Vec<(Vec<u8>, Slots)>, Vec<u8>);

/// `premise` as both spellings begin on it, read and then spelled with every
/// variable keeping its name.
fn read(premise: &Premise, keyed: Keyed) -> Result<Read> {
    let premises = oriented(from_ref(premise), true)?.into_owned();
    let premises = match unjoined(&premises)? {
        Some(premises) => narrowed(premises),
        None => premises,
    };
    let locals: Vec<String> = variables(&premises)
        .into_iter()
        .filter(|name| name != "this")
        .collect();
    let holes: Rename = locals
        .iter()
        .map(|name| (name.clone(), HOLE.to_string()))
        .collect();
    let mut together = Together::beside(&locals);
    let mut atoms = Vec::new();
    let mut plain = Vec::new();
    let mut classes = Vec::new();
    for premise in &premises {
        let (premise, named) = unnamed(&unsaid(premise)?, &holes)?;
        let class = tied(named);
        let holed = rename_premises(from_ref(&premise), &holes)?;
        let shape = keyed.premise(&holed[0]).expect("a wire form");
        let class_of = class.as_ref();
        atoms.push(premise_atom(
            shape,
            &premise,
            class_of,
            keyed,
            true,
            &locals,
            &mut together,
        )?);
        plain.push(premise);
        classes.push(class);
    }
    atoms.extend(together.atoms().iter().cloned());

    // The variables made are called by the order the atoms give them; those of
    // the premise keep their names.
    let slots = atoms.iter().flat_map(|atom| &atom.slots);
    let made: BTreeSet<String> = slots
        .filter(|(_, name)| together.is_made(name))
        .map(|(_, name)| name.clone())
        .collect();
    let made: Vec<String> = made.into_iter().collect();
    let order = labelling(&made, &atoms).expect("within the bound");
    let called: Rename = order
        .into_iter()
        .zip(0..)
        .map(|(name, at)| (name, format!("made {at}")))
        .collect();
    let mut written: Vec<(Vec<u8>, Slots)> = atoms
        .into_iter()
        .map(|atom| {
            let slots = atom.slots.into_iter();
            let mut slots: Slots = slots
                .map(|(key, name)| (key, called.get(&name).cloned().unwrap_or(name)))
                .collect();
            slots.sort();
            (atom.shape, slots)
        })
        .collect();
    written.sort();

    let given: Rename = locals
        .iter()
        .map(|name| (name.clone(), name.clone()))
        .collect();
    let nothing = Writes {
        assert: Vec::new(),
        retract: Vec::new(),
    };
    let (spelled, _) = spell_writes(&nothing, &[], &plain, &classes, &given, keyed)?;
    Ok((written, spelled))
}

/// Every kind of premise, and every place in one a spelling keeps no order of,
/// each of four variables. What is not a premise by itself is left out.
fn kinds([a, b, c, d]: [&Value; 4]) -> Vec<(&'static str, Value)> {
    let typed = |of: &Value| json!({ "?": { "name": of["?"]["name"], "type": { "type": { "entity": {} } } } });
    let this = || json!({ "?": { "name": "this" } });
    let equal =
        |this: Value, is: Value| json!({ "assert": "==", "where": { "this": this, "is": is } });
    let reads = |the: &str, of: &Value, is: Value| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": of, "is": is }
        })
    };
    let set = |members: Value| json!({ "match": { "members": members } });
    let field = || json!({ "the": "log/a", "cardinality": "many" });
    let keyed = || {
        json!({
            "the": { "domain": "log.k", "keyed": "dictionary" },
            "cardinality": "many"
        })
    };
    let layered = |slot: &str| {
        json!({
            "the": "log/a", "cardinality": "many", "as": "entity:",
            "in": { "?": { "name": slot } }
        })
    };
    let fields = |f: Value, g: Value| {
        json!({
            "assert": { "with": { "f": field(), "g": field() } },
            "where": { "this": this(), "f": f, "g": g }
        })
    };
    let two = |the: &str, one: &str, other: &str| json!({ "assert": the, "where": { one: a, other: b, "is": c } });
    vec![
        ("an equality", equal(a.clone(), b.clone())),
        ("one side typed", equal(typed(a), b.clone())),
        ("the other side typed", equal(a.clone(), typed(b))),
        ("both sides typed", equal(typed(a), typed(b))),
        ("a constant side", equal(a.clone(), json!(1))),
        ("a constant first", equal(json!(1), a.clone())),
        ("the subject", equal(this(), a.clone())),
        ("the subject, a side typed", equal(this(), typed(a))),
        (
            "a tuple",
            equal(a.clone(), json!({ "match": { "tuple": [b, c, d] } })),
        ),
        ("a set", equal(a.clone(), set(json!([b, c, d])))),
        ("a set, first", equal(set(json!([b, c, d])), a.clone())),
        (
            "a set of pairs",
            equal(
                this(),
                set(json!([{ "tuple": [a, b] }, { "tuple": [c, d] }])),
            ),
        ),
        (
            "a set of sets",
            equal(
                this(),
                set(json!([{ "members": [a, b] }, { "members": [c, d] }])),
            ),
        ),
        (
            "a set of sets in tuples",
            equal(
                this(),
                set(json!([
                    { "tuple": [{ "members": [a, b] }, 1] },
                    { "tuple": [{ "members": [c, d] }, 1] }
                ])),
            ),
        ),
        (
            "a set of maps",
            equal(
                this(),
                set(json!([
                    { "map": [[{ "text:": "x" }, a], [{ "text:": "y" }, b]] },
                    { "map": [[{ "text:": "x" }, c], [{ "text:": "y" }, d]] }
                ])),
            ),
        ),
        ("a read", reads("log/to", a, b.clone())),
        ("a read of a number", reads("log/n", a, json!(1.0))),
        (
            "a read in a layer",
            json!({
                "assert": { "the": { "symbol:": "log/to" }, "cardinality": "many" },
                "where": { "of": a, "is": b, "in": c }
            }),
        ),
        (
            "less",
            json!({ "assert": "<", "where": { "of": a, "with": b } }),
        ),
        (
            "at least",
            json!({ "assert": ">=", "where": { "of": a, "with": b } }),
        ),
        ("a sum", two("math/sum", "of", "with")),
        ("a quotient", two("math/quotient", "of", "by")),
        ("alike fields", fields(a.clone(), b.clone())),
        (
            "alike fields of pairs",
            fields(
                json!({ "match": { "tuple": [a, b] } }),
                json!({ "match": { "tuple": [c, d] } }),
            ),
        ),
        (
            "alike fields of sets",
            fields(set(json!([a, b])), set(json!([c, d]))),
        ),
        (
            "alike fields by key",
            json!({
                "assert": { "with": { "f": keyed(), "g": keyed() } },
                "where": { "this": this(), "f": a, "f/key": b, "g": c, "g/key": d }
            }),
        ),
        (
            "alike fields in layers",
            json!({
                "assert": { "with": { "f": layered("l"), "g": layered("m") } },
                "where": { "this": this(), "f": a, "l": b, "g": c, "m": d }
            }),
        ),
    ]
}

/// Every kind of premise, asserted and not, under every trade of its four
/// variables: two are read alike exactly where they are spelled alike, by the
/// spelling an identity is made of and by the exact one. Read alike where they
/// are not one, two rules are numbered as one, and a stored fold has two names.
/// Read apart where they are one, a rule has two identities.
#[dialog_common::test]
fn it_reads_two_premises_alike_only_where_they_are_one() -> Result<()> {
    let mut trades: Vec<[usize; 4]> = Vec::new();
    for at in 0..256 {
        let trade = [at / 64, at / 16 % 4, at / 4 % 4, at % 4];
        if trade.iter().collect::<BTreeSet<_>>().len() == 4 {
            trades.push(trade);
        }
    }
    let variables = ["a", "b", "c", "d"].map(|name| json!({ "?": { "name": name } }));
    let count = kinds(variables.each_ref()).len();
    for keyed in [Keyed::Identity, Keyed::Exactly] {
        for at in 0..count {
            for unless in [false, true] {
                let mut all: Vec<Read> = Vec::new();
                let mut called = "";
                for trade in &trades {
                    let (what, written) =
                        kinds(trade.map(|variable| &variables[variable])).swap_remove(at);
                    called = what;
                    let proposition: Proposition = serde_json::from_value(written)?;
                    let premise = match unless {
                        true => Premise::Unless(Negation(proposition)),
                        false => Premise::Assert(proposition),
                    };
                    all.push(read(&premise, keyed)?);
                }
                for (one, trade) in all.iter().zip(&trades) {
                    for (other, traded) in all.iter().zip(&trades) {
                        assert_eq!(
                            one.0 == other.0,
                            one.1 == other.1,
                            "{called}, {keyed:?}, unless: {unless}, {trade:?} and {traded:?}"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}
