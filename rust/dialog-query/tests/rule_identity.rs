//! A rule's identity against an isomorphism oracle of its own, over
//! small random rules: layers, fields reading in each other's layers,
//! fields of one attribute, alike branches, and slots, fields and
//! variables named alike or like the canonical names.
//!
//! Every rule is written several ways, its variables, fields and slots
//! renamed and its premises reordered, and every way gives one identity
//! and one body. Two rules share an identity exactly when the oracle,
//! which tries every naming of their variables, finds them one rule.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;

use dialog_query::rule::DeductiveRuleDescriptor;
use serde_json::{Value, json};

/// How many random rules are checked.
const RULES: usize = 2000;
/// How many ways each is written beside the first.
const SPELLINGS: usize = 3;
/// The seed every run starts from.
const SEED: u64 = 0x005e_ed0f_d1a1_0600;

/// A splitmix64 stream: the same rules every run.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number below `bound`.
    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }

    /// One in `odds`.
    fn chance(&mut self, odds: usize) -> bool {
        self.below(odds) == 0
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for at in (1..items.len()).rev() {
            let other = self.below(at + 1);
            items.swap(at, other);
        }
    }

    /// `count` names from `pool`, no two alike, in a random order.
    fn names(&mut self, pool: &[&str], count: usize) -> Vec<String> {
        let mut pool: Vec<&str> = pool.to_vec();
        self.shuffle(&mut pool);
        pool.into_iter().take(count).map(String::from).collect()
    }
}

/// What a term is: a variable of the rule, by number (`0` is `this`,
/// `1` is `x`, the head's field), or a blank.
#[derive(Clone, Copy, Debug)]
enum Term {
    Variable(usize),
    Blank,
}

/// The layer a field reads in.
#[derive(Clone, Copy, Debug)]
enum Layer {
    Any,
    Control,
    /// A slot of the premise, by number.
    Slot(usize),
    /// Another field of the premise (or itself), by number: the slot
    /// named like it.
    Field(usize),
}

#[derive(Clone, Debug)]
struct Field {
    attribute: usize,
    value: Term,
    layer: Layer,
}

#[derive(Clone, Debug)]
struct Premise {
    this: Term,
    fields: Vec<Field>,
    /// Each slot's binding, or none when it is left unbound.
    slots: Vec<Option<Term>>,
}

#[derive(Clone, Debug)]
struct Rule {
    variables: usize,
    premises: Vec<Premise>,
}

const ATTRIBUTES: [&str; 3] = ["p/a", "p/b", "p/c"];

/// Names a field or slot may take: like each other, like variables, like
/// the canonical names and like positions.
const KEYS: [&str; 13] = [
    "a", "b", "c", "f0", "f1", "f2", "s", "t", "y", "z", "~0", "#0", "#1",
];

/// Names a variable but `this` and `x` may take.
const VARIABLES: [&str; 11] = ["y", "z", "w", "a", "f0", "f1", "s", "~0", "~1", "#0", "v1"];

fn term(random: &mut Random, variables: usize) -> Term {
    if random.chance(5) {
        Term::Blank
    } else {
        Term::Variable(random.below(variables))
    }
}

/// A small random rule. Its first premise is of `this` and binds `x`.
fn generate(random: &mut Random) -> Rule {
    let variables = 2 + random.below(3);
    let count = 1 + random.below(3);
    let mut premises: Vec<Premise> = (0..count)
        .map(|_| {
            let fields = 1 + random.below(3);
            let slots = random.below(3);
            let slot_terms: Vec<Option<Term>> = (0..slots)
                .map(|_| {
                    if random.chance(3) {
                        None
                    } else {
                        Some(term(random, variables))
                    }
                })
                .collect();
            let mut fields: Vec<Field> = (0..fields)
                .map(|_| Field {
                    // Mostly one attribute, so fields tie.
                    attribute: if random.chance(2) { 2 } else { random.below(3) },
                    value: term(random, variables),
                    layer: Layer::Any,
                })
                .collect();
            let width = fields.len();
            for field in &mut fields {
                field.layer = match random.below(6) {
                    0 | 1 => Layer::Any,
                    2 => Layer::Control,
                    3 if slots > 0 => Layer::Slot(random.below(slots)),
                    _ => Layer::Field(random.below(width)),
                };
            }
            Premise {
                this: term(random, variables),
                fields,
                slots: slot_terms,
            }
        })
        .collect();
    premises[0].this = Term::Variable(0);
    premises[0].fields[0].value = Term::Variable(1);
    let mut rule = Rule {
        variables,
        premises,
    };
    // An alike branch: a premise again, its variables but `this` and `x`
    // new ones.
    if random.chance(3) {
        let copied = rule.premises[random.below(rule.premises.len())].clone();
        let base = rule.variables;
        let fresh = |term: Term| match term {
            Term::Variable(at) if at >= 2 => Term::Variable(base + at - 2),
            term => term,
        };
        let copy = Premise {
            this: fresh(copied.this),
            fields: copied
                .fields
                .iter()
                .map(|field| Field {
                    value: fresh(field.value),
                    ..field.clone()
                })
                .collect(),
            slots: copied.slots.iter().map(|slot| slot.map(fresh)).collect(),
        };
        rule.variables += rule.variables - 2;
        rule.premises.push(copy);
    }
    // Only slots a field reads in are written.
    for premise in &mut rule.premises {
        let used: Vec<bool> = (0..premise.slots.len())
            .map(|slot| {
                premise
                    .fields
                    .iter()
                    .any(|field| matches!(field.layer, Layer::Slot(at) if at == slot))
            })
            .collect();
        for (slot, used) in used.into_iter().enumerate() {
            if !used {
                premise.slots[slot] = None;
            }
        }
    }
    rule
}

fn var(name: &str) -> Value {
    json!({ "?": { "name": name } })
}

/// `rule` written with random names and its premises in random order.
fn spell(rule: &Rule, random: &mut Random) -> Value {
    let mut names = vec!["this".to_string(), "x".to_string()];
    names.extend(random.names(&VARIABLES, rule.variables - 2));
    let term = |term: Term| match term {
        Term::Variable(at) => var(&names[at]),
        Term::Blank => json!({ "?": {} }),
    };
    let mut when: Vec<Value> = rule
        .premises
        .iter()
        .map(|premise| {
            let keys = random.names(&KEYS, premise.fields.len() + premise.slots.len());
            let (fields, slots) = keys.split_at(premise.fields.len());
            let mut with = serde_json::Map::new();
            let mut bound = serde_json::Map::new();
            bound.insert("this".into(), term(premise.this));
            for (field, name) in premise.fields.iter().zip(fields) {
                let mut descriptor = json!({ "the": ATTRIBUTES[field.attribute], "as": "entity:" });
                match field.layer {
                    Layer::Any => {}
                    Layer::Control => descriptor["in"] = "control:".into(),
                    Layer::Slot(at) => descriptor["in"] = var(&slots[at]),
                    Layer::Field(at) => descriptor["in"] = var(&fields[at]),
                }
                with.insert(name.clone(), descriptor);
                bound.insert(name.clone(), term(field.value));
            }
            for (slot, name) in premise.slots.iter().zip(slots) {
                if let Some(slot) = slot {
                    bound.insert(name.clone(), term(*slot));
                }
            }
            json!({ "assert": { "with": with }, "where": bound })
        })
        .collect();
    random.shuffle(&mut when);
    json!({
        "deduce": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
        "when": when
    })
}

/// The identity and body of `spelled`, or the error compiling it gives.
fn compile(spelled: &Value) -> Result<(String, Vec<u8>), String> {
    let descriptor: DeductiveRuleDescriptor =
        serde_json::from_value(spelled.clone()).map_err(|error| error.to_string())?;
    let rule = descriptor.compile().map_err(|error| format!("{error:?}"))?;
    Ok((rule.this().to_string(), rule.encode()))
}

/// What a term or layer stands for once the rule is read: a variable,
/// numbered past the rule's own for one only a blank or an unbound slot
/// names, the `control:` layer, or any layer.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Meant {
    Variable(usize),
    Control,
    Any,
}

/// A field as read: its attribute, what its value is and the layer it
/// is read in.
type Read = (usize, Meant, Meant);

/// The oracle's canonical form of `rule`: each premise its `this` and the
/// multiset of its fields as attribute, value and layer, each premise
/// once, every layer
/// what it means (a field's parameter its binding, a slot its binding,
/// both a variable of their own when unbound), a variable named once a
/// blank, and of every naming of the other variables, the least.
fn oracle(rule: &Rule) -> String {
    let mut next = rule.variables;
    let mut fresh = || {
        next += 1;
        next - 1
    };
    let meant = |term: Term, fresh: &mut dyn FnMut() -> usize| match term {
        Term::Variable(at) => Meant::Variable(at),
        Term::Blank => Meant::Variable(fresh()),
    };
    let mut premises: Vec<(Meant, Vec<Read>)> = Vec::new();
    for premise in &rule.premises {
        let this = meant(premise.this, &mut fresh);
        let values: Vec<Meant> = premise
            .fields
            .iter()
            .map(|field| meant(field.value, &mut fresh))
            .collect();
        let slots: Vec<Meant> = premise
            .slots
            .iter()
            .map(|slot| match slot {
                Some(term) => meant(*term, &mut fresh),
                None => Meant::Variable(fresh()),
            })
            .collect();
        let fields = premise
            .fields
            .iter()
            .zip(&values)
            .map(|(field, value)| {
                let layer = match field.layer {
                    Layer::Any => Meant::Any,
                    Layer::Control => Meant::Control,
                    Layer::Slot(at) => slots[at],
                    Layer::Field(at) => values[at],
                };
                (field.attribute, *value, layer)
            })
            .collect();
        premises.push((this, fields));
    }
    // How often each variable occurs, the head's `x` once more.
    let mut uses: BTreeMap<usize, usize> = BTreeMap::new();
    uses.insert(1, 1);
    for (this, fields) in &premises {
        let mut count = |meant: &Meant| {
            if let Meant::Variable(at) = meant {
                *uses.entry(*at).or_default() += 1;
            }
        };
        count(this);
        for (_, value, layer) in fields {
            count(value);
            count(layer);
        }
    }
    let free: Vec<usize> = uses
        .iter()
        .filter(|(at, uses)| **at >= 2 && **uses > 1)
        .map(|(at, _)| *at)
        .collect();
    let mut best: Option<String> = None;
    let mut order: Vec<usize> = (0..free.len()).collect();
    loop {
        let label = |meant: &Meant| -> String {
            match meant {
                Meant::Any => "-".into(),
                Meant::Control => "C".into(),
                Meant::Variable(0) => "T".into(),
                Meant::Variable(1) => "X".into(),
                Meant::Variable(at) => match free.iter().position(|free| free == at) {
                    Some(place) => format!("v{}", order[place]),
                    None => "_".into(),
                },
            }
        };
        let mut spelled: Vec<String> = premises
            .iter()
            .map(|(this, fields)| {
                let mut fields: Vec<String> = fields
                    .iter()
                    .map(|(attribute, value, layer)| {
                        format!("{attribute}:{}@{}", label(value), label(layer))
                    })
                    .collect();
                fields.sort();
                format!("{}{{{}}}", label(this), fields.join(","))
            })
            .collect();
        // A premise twice is the premise once.
        spelled.sort();
        spelled.dedup();
        let spelled = spelled.join(";");
        if best.as_ref().is_none_or(|best| spelled < *best) {
            best = Some(spelled);
        }
        if !permute(&mut order) {
            break;
        }
    }
    best.unwrap_or_default()
}

/// The next permutation in lexicographic order, false past the last.
fn permute(order: &mut [usize]) -> bool {
    let Some(pivot) = (1..order.len()).rev().find(|&at| order[at - 1] < order[at]) else {
        return false;
    };
    let Some(swap) = (pivot..order.len())
        .rev()
        .find(|&at| order[at] > order[pivot - 1])
    else {
        return false;
    };
    order.swap(pivot - 1, swap);
    order[pivot..].reverse();
    true
}

/// Every way of writing a random rule gives one identity and one body,
/// and two rules share an identity exactly when the oracle finds them
/// one rule.
#[dialog_common::test]
fn it_gives_one_identity_to_a_rule_and_none_other() {
    let mut random = Random(SEED);
    let mut identities: BTreeMap<String, String> = BTreeMap::new();
    let mut forms: BTreeMap<String, (String, Value)> = BTreeMap::new();
    let mut compiled = 0;
    for case in 0..RULES {
        let rule = generate(&mut random);
        let first = spell(&rule, &mut random);
        let given = compile(&first);
        for _ in 0..SPELLINGS {
            let other = spell(&rule, &mut random);
            let respelled = compile(&other);
            match (&given, &respelled) {
                (Ok(given), Ok(respelled)) => {
                    assert_eq!(
                        given.0, respelled.0,
                        "case {case}: one rule, two identities\n{first}\n{other}"
                    );
                    assert_eq!(
                        given.1, respelled.1,
                        "case {case}: one rule, two bodies\n{first}\n{other}"
                    );
                }
                (Err(_), Err(_)) => {}
                _ => panic!(
                    "case {case}: compiles one way and not another\n{first}: {given:?}\n{other}: {respelled:?}"
                ),
            }
        }
        let Ok((identity, _)) = given else {
            continue;
        };
        compiled += 1;
        let form = oracle(&rule);
        if let Some(known) = identities.get(&form) {
            assert_eq!(
                *known, identity,
                "case {case}: one rule by the oracle, two identities\n{form}\n{first}"
            );
        } else {
            identities.insert(form.clone(), identity.clone());
        }
        if let Some((known, earlier)) = forms.get(&identity) {
            assert_eq!(
                *known, form,
                "case {case}: two rules by the oracle, one identity\n{earlier}\n{first}"
            );
        } else {
            forms.insert(identity, (form, first));
        }
    }
    println!(
        "{compiled} of {RULES} random rules compiled, each written {} ways: {} rules apart",
        SPELLINGS + 1,
        identities.len()
    );
    assert!(
        compiled > RULES / 2,
        "{compiled} of {RULES} random rules compiled"
    );
    assert!(
        identities.len() < compiled,
        "{} rules apart among {compiled}: none met again",
        identities.len()
    );
}
