//! A map, a list or a set of constants is the value it is wherever a rule
//! holds it: the rule its stored body reads back as is the rule that was
//! stored, however the constant is written and on whichever side of an `=`
//! (#2058).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::slice::from_ref;

use anyhow::Result;
use serde_json::{Value, json};

use crate::Entity;
use crate::rule::DeduceDescriptor;
use crate::rule::deductive::DeductiveRule;

fn variable(name: &str) -> Value {
    json!({ "?": { "name": name } })
}

fn equal(this: &Value, is: &Value) -> Value {
    json!({ "assert": "==", "where": { "this": this, "is": is } })
}

/// A read of `is` under a relation of values of any type.
fn reads(is: &Value) -> Value {
    json!({
        "assert": { "with": { "value": { "the": "xyz.r/x" } } },
        "where": { "this": variable("this"), "value": is }
    })
}

/// The write of `is` under the relation named `name`.
fn writes(name: &str, is: &Value) -> Value {
    json!({
        "attribute": { "the": name, "cardinality": "many" },
        "of": variable("this"),
        "is": is
    })
}

/// [`stored_with`], for a head of one fact.
fn stored(when: &[Value], unless: &[Value]) -> Result<(Entity, Entity, usize)> {
    stored_with(&[writes("xyz.o/r", &variable("v"))], when, unless)
}

/// What a rule is stored as, what its stored body reads back as, and how many
/// premises it keeps, or why it is refused. It says the facts of `head`, and
/// holds `when`, and not `unless`, beside a read of `?v`.
fn stored_with(
    head: &[Value],
    when: &[Value],
    unless: &[Value],
) -> Result<(Entity, Entity, usize)> {
    let mut held = vec![json!({
        "assert": { "with": { "read": { "the": "xyz.c/v" } } },
        "where": { "this": variable("this"), "read": variable("v") }
    })];
    held.extend(when.iter().cloned());
    let mut written = json!({
        "deduce": head,
        "when": held,
    });
    if !unless.is_empty() {
        written["unless"] = json!(unless);
    }
    let descriptor: DeduceDescriptor = serde_json::from_value(written.clone())?;
    let rule = descriptor.compile()?;
    // In the spelling of a rule no branch stores too.
    let laid = rule.clone().laid();
    let read = DeductiveRule::read_unstored(&laid.encode())
        .unwrap_or_else(|| panic!("{written} does not read back"));
    assert_eq!(read.this(), laid.this(), "{written}");
    let read = DeductiveRule::restore(&rule.stored())
        .unwrap_or_else(|error| panic!("{written} is not restored: {error:?}"));
    let kept = rule.canonical_descriptor().expect("a rule of writes");
    Ok((rule.this(), read.this(), kept.deduce.when.len()))
}

/// The same constant with a natural and with a float in it, in each kind of
/// composite.
fn constants() -> Vec<[Value; 2]> {
    let symbol = json!({ "symbol:": "a/b" });
    let of = |one: Value| {
        [
            json!({ "tuple": [one] }),
            json!({ "list": [one] }),
            json!({ "set": [one] }),
            json!({ "tuple": [symbol, one] }),
            json!({ "tuple": [{ "text:": "x" }, one] }),
            json!({ "tuple": [{ "tuple": [one] }] }),
            json!({ "map": [[{ "text:": "k" }, one]] }),
        ]
        .map(|pattern| json!({ "match": pattern }))
    };
    let natural = of(json!({ "natural:": 1 }));
    let float = of(json!({ "float:": 1.0 }));
    natural.into_iter().zip(float).map(Into::into).collect()
}

/// One constant is one premise, whichever side it is on, with `1` or `1.0`
/// and written once or twice, and the rule reads back as itself.
#[dialog_common::test]
fn it_reads_back_a_rule_with_a_constant_on_either_side() -> Result<()> {
    for [one, same] in constants() {
        // The names decide nothing, though the sides are ordered by them.
        for name in ["h", "a", "z"] {
            let name = variable(name);
            let (rule, read, _) = stored(&[equal(&name, &one)], &[])?;
            assert_eq!(rule, read, "{one}");
            for spelled in [
                vec![equal(&one, &name)],
                vec![equal(&same, &name)],
                vec![equal(&name, &one), equal(&name, &same)],
                vec![equal(&same, &name), equal(&name, &one)],
                vec![equal(&one, &name), equal(&one, &name)],
            ] {
                let found = stored(&spelled, &[])?;
                assert_eq!(found, (rule.clone(), rule.clone(), 2), "{spelled:?}");
            }
        }
        // `?v` has a value, so an `=` of it can be asked under `unless`.
        let v = variable("v");
        let (rule, read, _) = stored(&[], &[equal(&v, &one)])?;
        assert_eq!(rule, read, "unless {one}");
        assert_eq!(rule, stored(&[], &[equal(&same, &v)])?.0, "unless {one}");
        let twice = [equal(&one, &v), equal(&v, &same)];
        assert_eq!(rule, stored(&[], &twice)?.0, "unless {one}, twice");
    }
    Ok(())
}

/// A number past 64 bits is a whole number inside a constant, and the rule
/// that holds one reads back as itself: a body was refused as one that does
/// not decode, since what reads it holds a constant as JSON, which has no such
/// number.
#[dialog_common::test]
fn it_reads_back_a_rule_with_a_number_past_64_bits() -> Result<()> {
    let h = variable("h");
    for number in [1e19, 1e30, -1e30, 1e38, 1e39, 1e300] {
        let one = json!({ "float:": number });
        for constant in [
            json!({ "match": { "tuple": [one] } }),
            json!({ "match": { "set": [one] } }),
            json!({ "match": { "map": [[one, { "list": [one] }]] } }),
        ] {
            let read = [reads(&constant)];
            for spelled in [&[equal(&h, &constant)], &[equal(&constant, &h)], &read] {
                let (rule, read, _) = stored(spelled, &[])?;
                assert_eq!(rule, read, "{spelled:?}");
            }
        }
    }
    Ok(())
}

/// A constant inside a pattern that holds a variable stays part of the
/// pattern, and the rule reads back as itself, beside the same with `1.0`
/// too.
#[dialog_common::test]
fn it_reads_back_a_rule_with_a_constant_inside_a_pattern() -> Result<()> {
    let within = |one: Value| {
        let nested = json!({ "tuple": [one] });
        json!({ "match": { "tuple": [variable("v"), nested] } })
    };
    let (one, same) = (
        within(json!({ "natural:": 1 })),
        within(json!({ "float:": 1.0 })),
    );
    let h = variable("h");
    for spelled in [
        vec![equal(&h, &one)],
        vec![equal(&one, &h)],
        vec![equal(&h, &one), equal(&h, &same)],
        vec![equal(&one, &h), equal(&h, &same)],
        vec![equal(&h, &one), equal(&same, &h)],
        vec![equal(&one, &h), equal(&same, &h)],
        vec![equal(&one, &same)],
    ] {
        let (rule, read, _) = stored(&spelled, &[])?;
        assert_eq!(rule, read, "{spelled:?}");
    }
    Ok(())
}

/// A fact a head says twice is said once: the rule is the one that says it
/// once, over a body of two premises that nothing but the head tells apart
/// (#2068).
#[dialog_common::test]
fn it_reads_back_a_rule_that_says_a_fact_twice() -> Result<()> {
    let when = [reads(&variable("a")), reads(&variable("b"))];
    for name in ["a", "b"] {
        let said = writes("xyz.o/e", &variable(name));
        let other = writes("xyz.o/f", &variable("v"));
        let once = stored_with(from_ref(&said), &when, &[])?;
        assert_eq!(once.0, once.1);
        assert_eq!(
            stored_with(&[said.clone(), said.clone()], &when, &[])?,
            once
        );
        let once = stored_with(&[said.clone(), other.clone()], &when, &[])?;
        assert_eq!(once.0, once.1);
        assert_eq!(stored_with(&[said.clone(), other, said], &when, &[])?, once);
    }
    Ok(())
}

/// Numbers that are the same every run (splitmix64).
struct Dice(u64);

impl Dice {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mixed ^ (mixed >> 31)) % bound as u64) as usize
    }

    /// A part of a pattern, down to `depth`, a variable one time in six where
    /// `varies`.
    fn part(&mut self, depth: usize, varies: bool) -> Value {
        if varies && self.below(6) == 0 {
            return variable(["v", "h", "g"][self.below(3)]);
        }
        if depth > 0 && self.below(3) == 0 {
            return self.composite(depth - 1, varies);
        }
        let parts = [
            json!({ "natural:": 1 }),
            json!({ "float:": 1.0 }),
            json!({ "integer:": 1 }),
            json!({ "natural:": 2 }),
            json!({ "float:": 1.5 }),
            json!({ "text:": "x" }),
            json!({ "symbol:": "a/b" }),
            json!({ "natural:": u64::MAX }),
            json!({ "integer:": i64::MIN }),
            json!({ "float:": 1e19 }),
            json!({ "float:": -1e30 }),
            json!({ "float:": 1e300 }),
            json!({ "float:": 1e-30 }),
            json!({ "decimal:": "0.1" }),
            json!({ "boolean:": true }),
            json!({ "entity:": "id:a" }),
            json!({ "text:": "id:a" }),
            json!({ "bytes:": [1, 2] }),
        ];
        // The first few half of the time, so that some are drawn twice.
        let among = [7, parts.len()][self.below(2)];
        parts[self.below(among)].clone()
    }

    fn composite(&mut self, depth: usize, varies: bool) -> Value {
        let size = self.below(3);
        match self.below(4) {
            0 => {
                let entry =
                    |at: usize| json!([{ "text:": format!("k{at}") }, self.part(depth, varies)]);
                json!({ "map": (0..size).map(entry).collect::<Vec<_>>() })
            }
            kind => {
                let parts: Vec<Value> = (0..size).map(|_| self.part(depth, varies)).collect();
                json!({ (["tuple", "list", "set"][kind - 1]): parts })
            }
        }
    }

    fn side(&mut self) -> Value {
        match self.below(2) {
            0 => variable(["h", "g", "v"][self.below(3)]),
            _ => {
                let varies = self.below(3) == 0;
                json!({ "match": self.composite(2, varies) })
            }
        }
    }

    fn premise(&mut self) -> Value {
        match self.below(4) {
            0 => reads(&self.side()),
            _ => equal(&self.side(), &self.side()),
        }
    }
}

/// Every rule that compiles reads back as itself: over drawn premises that
/// hold constants, on either side of an `=` or read by a relation, some
/// written twice, asserted or under `unless`, and heads that say a fact twice.
#[dialog_common::test]
fn it_reads_back_every_rule_as_the_rule_it_stored() {
    let mut dice = Dice(2058);
    let (mut compiled, mut negated) = (0, 0);
    let mut wrong = Vec::new();
    for _ in 0..6000 {
        let mut when: Vec<Value> = (0..1 + dice.below(2)).map(|_| dice.premise()).collect();
        if dice.below(3) == 0 {
            when.push(when[0].clone());
        }
        let unless: Vec<Value> = (0..dice.below(2)).map(|_| dice.premise()).collect();
        let mut head = vec![writes("xyz.o/r", &variable("v"))];
        for _ in 0..dice.below(4) {
            let name = ["xyz.o/r", "xyz.o/s"][dice.below(2)];
            let is = match dice.below(4) {
                0 => json!({ "match": dice.composite(1, false) }),
                1 => dice.part(0, false),
                _ => variable(["v", "h", "g"][dice.below(3)]),
            };
            head.push(writes(name, &is));
        }
        let Ok((rule, read, _)) = stored_with(&head, &when, &unless) else {
            continue;
        };
        compiled += 1;
        negated += usize::from(!unless.is_empty());
        if rule != read {
            let (head, when, unless) = (json!(head), json!(when), json!(unless));
            wrong.push(format!("{head} when {when} unless {unless}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {compiled} are read back as another rule:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(8)].join("\n")
    );
    assert!(
        compiled > 1000 && negated > 100,
        "{compiled} compiled, {negated} with an unless"
    );
}
