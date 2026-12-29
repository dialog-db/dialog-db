//! A tool, not a test of the suite: the identity, the stored bytes and the
//! plans of 12,000 random rules, each written twice (its premises shuffled, its
//! variables, and in the small rules its fields, renamed).
//!
//! ```sh
//! PLANS_OUT=/tmp/plans.txt cargo test -p dialog-query --test compare_plans -- --nocapture
//! ```
//!
//! It prints each rule whose two writings cost another amount (#2363), and
//! writes a line for each writing to `PLANS_OUT`: run it on two commits and
//! `cmp` the files to see what a change moves. `PLANS_CASES=600` asks fewer,
//! `PLANS_SHOW=81` prints the two writings of case 81, its premises and each
//! step of its plans, `PLANS_WHY=1` why a rule is refused.
//!
//! The generator of the small rules is that of `rule_identity.rs`, with the
//! relation of an attribute premise written so that it reads.

#![cfg(not(target_arch = "wasm32"))]
#![allow(dead_code)]

use std::collections::BTreeMap;

use dialog_query::DeductiveRule;
use dialog_query::rule::DeductiveRuleDescriptor;
use serde_json::{Value, json};

/// How many random rules are checked.
const RULES: usize = 2000;
/// How many ways each is written beside the first.
const SPELLINGS: usize = 3;
/// The seed every run starts from.
const SEED: u64 = 0x005e_ed0f_d1a1_0601;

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
/// `1` the head's first field), or a blank.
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
    /// Read as `optional`: a premise's first field never is.
    optional: bool,
}

/// An attribute premise: its relation, one of the attributes or a
/// variable, the claim's value, and the layer it is read in, any or a
/// variable.
#[derive(Clone, Debug)]
struct Attribute {
    relation: Option<Term>,
    attribute: usize,
    is: Term,
    layer: Option<Term>,
}

#[derive(Clone, Debug)]
struct Premise {
    this: Term,
    fields: Vec<Field>,
    /// Each slot's binding, or none when it is left unbound.
    slots: Vec<Option<Term>>,
    /// An attribute premise in place of the concept one.
    attribute: Option<Attribute>,
    /// Under `unless`.
    negated: bool,
    /// The premise this one is written again as, word for word.
    copy_of: Option<usize>,
}

#[derive(Clone, Debug)]
struct Rule {
    variables: usize,
    /// The variables the head's fields bind, all of one attribute.
    heads: Vec<usize>,
    premises: Vec<Premise>,
}

const ATTRIBUTES: [&str; 3] = ["p/a", "p/b", "p/c"];

/// Names a field or slot may take: like each other, like variables, like
/// the canonical names and like positions.
const KEYS: [&str; 13] = [
    "a", "b", "c", "f0", "f1", "f2", "s", "t", "y", "z", "~0", "#0", "#1",
];

/// Names a head field, and so its variable, may take.
const HEADS: [&str; 4] = ["x", "u", "h", "g"];

/// Names a variable but `this` and the head's may take.
const VARIABLES: [&str; 11] = ["y", "z", "w", "a", "f0", "f1", "s", "~0", "~1", "#0", "v1"];

fn term(random: &mut Random, variables: usize) -> Term {
    if random.chance(5) {
        Term::Blank
    } else {
        Term::Variable(random.below(variables))
    }
}

/// A concept premise of random fields and slots.
fn concept(random: &mut Random, variables: usize) -> Premise {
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
        .map(|at| Field {
            // Mostly one attribute, so fields tie.
            attribute: if random.chance(2) { 2 } else { random.below(3) },
            value: term(random, variables),
            layer: Layer::Any,
            optional: at > 0 && random.chance(3),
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
        attribute: None,
        negated: false,
        copy_of: None,
    }
}

/// An attribute premise.
fn attribute(random: &mut Random, variables: usize) -> Premise {
    let relation = if random.chance(3) {
        Some(Term::Variable(random.below(variables)))
    } else {
        None
    };
    let layer = if random.chance(3) {
        Some(term(random, variables))
    } else {
        None
    };
    Premise {
        this: term(random, variables),
        fields: Vec::new(),
        slots: Vec::new(),
        attribute: Some(Attribute {
            relation,
            attribute: random.below(3),
            is: term(random, variables),
            layer,
        }),
        negated: false,
        copy_of: None,
    }
}

/// A small random rule. Its first premise is a concept premise of
/// `this` and binds the head's first field; a second head field of the
/// same attribute is bound there too.
fn generate(random: &mut Random) -> Rule {
    let two_heads = random.chance(4);
    let variables = if two_heads { 3 } else { 2 } + random.below(3);
    let heads = if two_heads { vec![1, 2] } else { vec![1] };
    let count = 1 + random.below(3);
    let mut premises: Vec<Premise> = (0..count)
        .map(|at| {
            if at > 0 && random.chance(4) {
                attribute(random, variables)
            } else {
                concept(random, variables)
            }
        })
        .collect();
    premises[0].this = Term::Variable(0);
    premises[0].fields[0].value = Term::Variable(1);
    if two_heads {
        premises[0].fields.push(Field {
            attribute: random.below(3),
            value: Term::Variable(2),
            layer: Layer::Any,
            optional: false,
        });
    }
    for premise in premises.iter_mut().skip(1) {
        premise.negated = random.chance(6);
    }
    let mut rule = Rule {
        variables,
        heads,
        premises,
    };
    // An alike branch: a premise again, its variables but `this` and the
    // first head's new ones.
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
            attribute: copied.attribute.as_ref().map(|read| Attribute {
                relation: read.relation.map(fresh),
                is: fresh(read.is),
                layer: read.layer.map(fresh),
                ..read.clone()
            }),
            negated: copied.negated,
            copy_of: None,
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
    // A premise written twice, word for word.
    if random.chance(4) {
        let at = random.below(rule.premises.len());
        let mut copy = rule.premises[at].clone();
        copy.copy_of = Some(at);
        rule.premises.push(copy);
    }
    rule
}

fn var(name: &str) -> Value {
    json!({ "?": { "name": name } })
}

/// `rule` written with random names and its premises in random order.
fn spell(rule: &Rule, random: &mut Random) -> Value {
    let mut names = vec!["this".to_string()];
    let heads = random.names(&HEADS, rule.heads.len());
    names.extend(heads.iter().cloned());
    names.extend(random.names(&VARIABLES, rule.variables - names.len()));
    let term = |term: Term| match term {
        Term::Variable(at) => var(&names[at]),
        Term::Blank => json!({ "?": {} }),
    };
    let mut written: Vec<(bool, Value)> = Vec::with_capacity(rule.premises.len());
    for premise in &rule.premises {
        if let Some(at) = premise.copy_of {
            let again = written[at].clone();
            written.push(again);
            continue;
        }
        let spelled = match &premise.attribute {
            Some(read) => {
                let the = match read.relation {
                    Some(relation) => term(relation),
                    None => json!({ "symbol:": ATTRIBUTES[read.attribute] }),
                };
                let mut bound = serde_json::Map::new();
                bound.insert("of".into(), term(premise.this));
                bound.insert("is".into(), term(read.is));
                if let Some(layer) = read.layer {
                    bound.insert("in".into(), term(layer));
                }
                json!({ "assert": { "the": the, "cardinality": "many" }, "where": bound })
            }
            None => {
                let keys = random.names(&KEYS, premise.fields.len() + premise.slots.len());
                let (fields, slots) = keys.split_at(premise.fields.len());
                let mut with = serde_json::Map::new();
                let mut bound = serde_json::Map::new();
                bound.insert("this".into(), term(premise.this));
                for (field, name) in premise.fields.iter().zip(fields) {
                    let mut descriptor =
                        json!({ "the": ATTRIBUTES[field.attribute], "as": "entity:" });
                    if field.optional {
                        descriptor["optional"] = true.into();
                    }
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
            }
        };
        written.push((premise.negated, spelled));
    }
    random.shuffle(&mut written);
    let when: Vec<Value> = written
        .iter()
        .filter(|(negated, _)| !negated)
        .map(|(_, premise)| premise.clone())
        .collect();
    let unless: Vec<Value> = written
        .iter()
        .filter(|(negated, _)| *negated)
        .map(|(_, premise)| premise.clone())
        .collect();
    let mut head = serde_json::Map::new();
    for name in &heads {
        head.insert(name.clone(), json!({ "the": "log/x", "as": "entity:" }));
    }
    let mut rule = json!({ "deduce": { "with": head }, "when": when });
    if !unless.is_empty() {
        rule["unless"] = unless.into();
    }
    rule
}

/// The identity and body of `spelled`, or the error compiling it gives.
fn compile(spelled: &Value) -> Result<(String, Vec<u8>), String> {
    let rule = compiled(spelled)?;
    Ok((rule.this().to_string(), rule.encode()))
}

/// `spelled` compiled, or the error compiling it gives.
fn compiled(spelled: &Value) -> Result<DeductiveRule, String> {
    let descriptor: DeductiveRuleDescriptor =
        serde_json::from_value(spelled.clone()).map_err(|error| error.to_string())?;
    descriptor.compile().map_err(|error| format!("{error:?}"))
}

/// The premises `rule` runs, compiled as a rule of their own.
fn running(case: usize, rule: &DeductiveRule) -> DeductiveRule {
    DeductiveRule::new(
        rule.conclusion().clone(),
        rule.analysis().premises().cloned().collect(),
    )
    .unwrap_or_else(|error| panic!("case {case}: the premises it runs compile: {error}"))
}

/// A rule that compiles is stored as the rule it is: its body decodes,
/// to the rule of its identity and its body, and the premises it runs
/// are that rule and run as the rule read back from its body runs.
fn assert_stored(case: usize, spelled: &Value) {
    let rule = compiled(spelled).unwrap_or_else(|error| panic!("case {case}: {error}"));
    let stored = rule.encode();
    let decoded = DeductiveRule::decode(&stored)
        .unwrap_or_else(|error| panic!("case {case}: its body decodes: {error}\n{spelled}"));
    assert_eq!(
        decoded.this(),
        rule.this(),
        "case {case}: its body is read back as the rule of its identity\n{spelled}"
    );
    assert_eq!(
        decoded.encode(),
        stored,
        "case {case}: its body is read back as the rule of its body\n{spelled}"
    );
    let runs = running(case, &rule);
    assert_eq!(
        runs.this(),
        rule.this(),
        "case {case}: the premises it runs are the rule of its identity\n{spelled}"
    );
    assert_eq!(
        runs.encode(),
        running(case, &decoded).encode(),
        "case {case}: it runs what the rule read back from its body runs\n{spelled}"
    );
}

/// The attribute the oracle reads an optional field of `attribute` as:
/// one apart from the required field of it.
const OPTIONAL: usize = 10;

/// What a term or layer stands for once the rule is read: a variable,
/// numbered past the rule's own for one only a blank or an unbound slot
/// names, the `control:` layer, or any layer.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Meant {
    Variable(usize),
    /// A variable nothing else reads.
    Blank,
    /// A layer only one premise's fields read, two or more of them, by
    /// its place among that premise's such layers.
    Local(usize),
    Control,
    Any,
}

/// A field as read: its attribute (past [`OPTIONAL`] for an optional
/// field), what its value is and the layer it is read in.
type Read = (usize, Meant, Meant);

/// A premise as read: whether it is under `unless`, its `this`, and its
/// fields, or for an attribute premise its relation and its one read.
type Read2 = (bool, Meant, Option<Meant>, Vec<Read>);

/// The oracle's canonical form of `rule`: each premise its `this` and the
/// multiset of its fields as attribute, value and layer (an attribute
/// premise its relation, value and layer), each premise once, every
/// layer what it means (a slot its binding, or a variable of its own
/// when unbound, as a slot named like a field always is), a variable named
/// once a blank, and of every naming of the variables but `this`, the
/// head's among themselves, the least.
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
    let mut premises: Vec<Read2> = Vec::new();
    for premise in &rule.premises {
        let this = meant(premise.this, &mut fresh);
        if let Some(read) = &premise.attribute {
            let relation = read.relation.map(|relation| meant(relation, &mut fresh));
            let is = meant(read.is, &mut fresh);
            let layer = match read.layer {
                Some(layer) => meant(layer, &mut fresh),
                None => Meant::Any,
            };
            let attribute = if relation.is_some() {
                9
            } else {
                read.attribute
            };
            premises.push((
                premise.negated,
                this,
                Some(relation.unwrap_or(Meant::Any)),
                vec![(attribute, is, layer)],
            ));
            continue;
        }
        let values: Vec<Meant> = premise
            .fields
            .iter()
            .map(|field| meant(field.value, &mut fresh))
            .collect();
        // What a slot named like each field reads in: what the premise
        // binds under the field's name is the field's value, so the slot
        // is one nothing binds, a layer of its own that every field
        // reading in it shares, as fields reading in one unbound slot do.
        let parameters: Vec<Meant> = premise
            .fields
            .iter()
            .map(|_| Meant::Variable(fresh()))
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
                    Layer::Field(at) => parameters[at],
                };
                let attribute = match field.optional {
                    true => OPTIONAL + field.attribute,
                    false => field.attribute,
                };
                (attribute, *value, layer)
            })
            .collect();
        premises.push((premise.negated, this, None, local(fields, rule.variables)));
    }
    // A variable read once is a blank, a premise twice is the premise
    // once, and an optional field whose value is a blank reads nothing,
    // so it is not read; dropping a repeat or a field can leave a
    // variable read once, so the three go on until none changes anything.
    let uses = loop {
        for (_, _, _, fields) in &mut premises {
            fields.retain(|(attribute, value, _)| *attribute < OPTIONAL || *value != Meant::Blank);
            relocal(fields);
            fields.sort();
        }
        premises.sort();
        premises.dedup();
        // How often each variable occurs, each head field's once more.
        let mut uses: BTreeMap<usize, usize> = BTreeMap::new();
        for head in &rule.heads {
            uses.insert(*head, 1);
        }
        for (_, this, relation, fields) in &premises {
            let mut count = |meant: &Meant| {
                if let Meant::Variable(at) = meant {
                    *uses.entry(*at).or_default() += 1;
                }
            };
            count(this);
            if let Some(relation) = relation {
                count(relation);
            }
            for (_, value, layer) in fields {
                count(value);
                count(layer);
            }
        }
        let once = |meant: &mut Meant| match meant {
            Meant::Variable(at) if *at >= 1 && uses.get(at) == Some(&1) => {
                *meant = Meant::Blank;
                true
            }
            _ => false,
        };
        let mut blanked = false;
        for (_, this, relation, fields) in &mut premises {
            blanked |= once(this);
            if let Some(relation) = relation {
                blanked |= once(relation);
            }
            for (_, value, layer) in fields {
                blanked |= once(value);
                blanked |= once(layer);
            }
        }
        if !blanked {
            break uses;
        }
    };
    let free: Vec<usize> = uses
        .iter()
        .filter(|(at, uses)| **at >= 1 && **uses > 1)
        .map(|(at, _)| *at)
        .collect();
    let mut best: Option<String> = None;
    let mut order: Vec<usize> = (0..free.len()).collect();
    loop {
        let label = |meant: &Meant| -> String {
            match meant {
                Meant::Any => "-".into(),
                Meant::Blank => "_".into(),
                Meant::Control => "C".into(),
                Meant::Local(at) => format!("L{at}"),
                Meant::Variable(0) => "T".into(),
                Meant::Variable(at) => match free.iter().position(|free| free == at) {
                    Some(place) if rule.heads.contains(at) => format!("H{}", order[place]),
                    Some(place) => format!("v{}", order[place]),
                    None => "_".into(),
                },
            }
        };
        let mut spelled: Vec<String> = premises
            .iter()
            .map(|(negated, this, relation, fields)| {
                let mut fields: Vec<String> = fields
                    .iter()
                    .map(|(attribute, value, layer)| {
                        format!("{attribute}:{}@{}", label(value), label(layer))
                    })
                    .collect();
                fields.sort();
                let relation = relation
                    .map(|relation| label(&relation))
                    .unwrap_or_default();
                let negated = if *negated { "!" } else { "" };
                format!(
                    "{negated}{relation}|{}{{{}}}",
                    label(this),
                    fields.join(",")
                )
            })
            .collect();
        // A premise twice is the premise once.
        spelled.sort();
        spelled.dedup();
        let mut heads: Vec<String> = rule
            .heads
            .iter()
            .map(|head| label(&Meant::Variable(*head)))
            .collect();
        heads.sort();
        let spelled = format!("{}=>{}", spelled.join(";"), heads.join(","));
        if best.as_ref().is_none_or(|best| spelled < *best) {
            best = Some(spelled);
        }
        if !permute(&mut order) {
            break;
        }
    }
    best.unwrap_or_default()
}

/// `fields` of one premise with each layer only they read, and two or
/// more of them read, as a [`Meant::Local`] numbered by where it is first
/// read once the fields are in order. Such a layer is a variable of the
/// oracle's own (numbered from `variables` on), named nowhere else, so
/// its number says nothing: two premises alike but for it are one.
fn local(fields: Vec<Read>, variables: usize) -> Vec<Read> {
    let own = |meant: &Meant| matches!(meant, Meant::Variable(at) if *at >= variables);
    let shared = |meant: &Meant| {
        own(meant) && fields.iter().filter(|(_, _, layer)| layer == meant).count() > 1
    };
    let masked = |meant: &Meant| match shared(meant) {
        true => Meant::Local(0),
        false => *meant,
    };
    let mut ordered: Vec<Read> = fields.clone();
    ordered.sort_by_key(|(attribute, value, layer)| (*attribute, *value, masked(layer)));
    let mut places: Vec<Meant> = Vec::new();
    ordered
        .iter()
        .map(|(attribute, value, layer)| {
            let layer = match shared(layer) {
                true => Meant::Local(match places.iter().position(|known| known == layer) {
                    Some(place) => place,
                    None => {
                        places.push(*layer);
                        places.len() - 1
                    }
                }),
                false => *layer,
            };
            (*attribute, *value, layer)
        })
        .collect()
}

/// `fields`, some dropped, with a [`Meant::Local`] layer only one of them
/// still reads a blank, and the others numbered afresh as [`local`] does.
fn relocal(fields: &mut [Read]) {
    let read = |at: usize, fields: &[Read]| {
        fields
            .iter()
            .filter(|(_, _, layer)| *layer == Meant::Local(at))
            .count()
    };
    let snapshot = fields.to_vec();
    for (_, _, layer) in fields.iter_mut() {
        if let Meant::Local(at) = layer
            && read(*at, &snapshot) < 2
        {
            *layer = Meant::Blank;
        }
    }
    let masked = |layer: &Meant| match layer {
        Meant::Local(_) => Meant::Local(0),
        layer => *layer,
    };
    fields.sort_by_key(|(attribute, value, layer)| (*attribute, *value, masked(layer)));
    let mut places: Vec<Meant> = Vec::new();
    for (_, _, layer) in fields.iter_mut() {
        if let Meant::Local(_) = layer {
            let place = match places.iter().position(|known| known == layer) {
                Some(place) => place,
                None => {
                    places.push(*layer);
                    places.len() - 1
                }
            };
            *layer = Meant::Local(place);
        }
    }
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
/// one rule. Each that compiles is stored as the rule it is (see
/// [`assert_stored`]).
#[allow(dead_code)]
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
        assert_stored(case, &first);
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

fn hash(text: &str) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in text.bytes() {
        hash = (hash ^ byte as u64).wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// The words of `text` in order of the alphabet, so that a set reads the same
/// in whatever order it is printed.
fn words(text: &str) -> String {
    let mut words: Vec<&str> = text
        .split(|c: char| !(c.is_alphanumeric() || "_./#~-:".contains(c)))
        .map(|word| word.trim_end_matches(':'))
        .map(|word| {
            if word.starts_with("__") && word[2..].chars().all(|c| c.is_ascii_digit()) {
                "__"
            } else {
                word
            }
        })
        .filter(|word| !word.is_empty() && !["Environment", "variables", "parts"].contains(word))
        .collect();
    words.sort();
    words.join(" ")
}

fn read(the: &str, kind: &str, of: Value, is: Value, how: usize) -> Value {
    match how {
        0 => {
            json!({ "assert": { "the": { "symbol:": the }, "cardinality": "many" }, "where": { "of": of, "is": is } })
        }
        1 => {
            json!({ "assert": { "with": { "value": { "the": the, "as": kind, "cardinality": "many" } } }, "where": { "this": of, "value": is } })
        }
        2 => {
            json!({ "assert": { "with": { "value": { "the": the, "as": kind, "in": "control:" } } }, "where": { "this": of, "value": is } })
        }
        _ => {
            json!({ "assert": { "with": { "value": { "the": the, "as": kind } } }, "where": { "this": of, "value": is } })
        }
    }
}

/// A random body by one of the shapes: (when, unless).
fn body(random: &mut Random, shape: usize) -> (Vec<Value>, Vec<Value>) {
    let v = |name: String| var(&name);
    let (mut when, mut unless) = (
        vec![read("p/head", "natural:", var("this"), var("x"), 3)],
        Vec::new(),
    );
    match shape {
        // Reads, sums, comparisons, equalities, unless, over few variables.
        0 | 1 | 6 => {
            let subjects = 1 + random.below(3);
            let numbers = match shape {
                1 => 2 + random.below(90),
                6 => 14 + random.below(16),
                _ => 2 + random.below(5),
            };
            let subject = |random: &mut Random| match random.below(subjects + 1) {
                0 => var("this"),
                at => var(&format!("s{at}")),
            };
            for at in 0..subjects + 1 {
                if at > 0 {
                    let how = random.below(4);
                    when.push(read(
                        "p/link",
                        "entity:",
                        var("this"),
                        v(format!("s{at}")),
                        how,
                    ));
                }
            }
            for at in 0..numbers {
                let of = subject(random);
                let how = random.below(4);
                let the = ["p/a", "p/b", "p/c"][random.below(3)];
                when.push(read(the, "natural:", of, v(format!("n{at}")), how));
            }
            let extra = random.below(5) + if shape == 1 { numbers / 2 } else { 0 };
            for at in 0..extra {
                let one = v(format!("n{}", random.below(numbers)));
                let other = v(format!("n{}", random.below(numbers)));
                let constant = json!(random.below(4));
                when.push(match random.below(9) {
                    0 | 1 => json!({ "assert": (["<", ">", "<=", ">="][random.below(4)]), "where": { "of": one, "with": other } }),
                    2 => json!({ "assert": (["<", ">", "<=", ">="][random.below(4)]), "where": { "of": one, "with": constant } }),
                    3 | 4 => json!({ "assert": "math/sum", "where": { "of": one, "with": other, "is": var(&format!("m{at}")) } }),
                    5 => json!({ "assert": "math/quotient", "where": { "of": one, "by": other, "is": var(&format!("m{at}")) } }),
                    6 => json!({ "assert": "==", "where": { "this": one, "is": other } }),
                    7 => json!({ "assert": "==", "where": { "this": one, "is": constant } }),
                    _ => json!({ "assert": { "with": { "a": { "the": "p/a", "as": "natural:" }, "b": { "the": "p/b", "as": "natural:", "optional": true } } }, "where": { "this": subject(random), "a": one, "b": var(&format!("o{at}")) } }),
                });
            }
            for _ in 0..random.below(3) {
                let is = v(format!("n{}", random.below(numbers)));
                let of = subject(random);
                unless.push(read(["p/a", "p/d"][random.below(2)], "natural:", of, is, 3));
            }
        }
        // Alike branches, of alike branches, some joined or marked.
        2 | 3 => {
            let (wide, deep) = if shape == 3 {
                (2 + random.below(20), 2 + random.below(5))
            } else {
                (2 + random.below(3), 1 + random.below(3))
            };
            let shared = random.chance(2);
            let how = random.below(4);
            for one in 0..wide {
                when.push(read(
                    "p/link",
                    "entity:",
                    var("this"),
                    v(format!("b{one}")),
                    how,
                ));
                for two in 0..deep {
                    when.push(read(
                        "p/a",
                        "natural:",
                        v(format!("b{one}")),
                        v(format!("c{one}x{two}")),
                        how,
                    ));
                    if shared {
                        when.push(json!({ "assert": "math/sum", "where": { "of": var("x"), "with": var(&format!("c{one}x{two}")), "is": var(&format!("d{one}x{two}")) } }));
                    }
                }
            }
            for _ in 0..random.below(4) {
                let mut pick = |letter: &str| var(&format!("{letter}{}", random.below(wide)));
                let (one, other) = (pick("b"), pick("b"));
                when.push(read("p/link", "entity:", one, other, how));
            }
            if random.chance(3) {
                unless.push(read(
                    "p/d",
                    "natural:",
                    v(format!("b{}", random.below(wide))),
                    var("x"),
                    3,
                ));
            }
            if random.chance(3) {
                let at = random.below(wide);
                when.push(json!({ "assert": "<", "where": { "of": var(&format!("c{at}x0")), "with": var(&format!("c{}x0", random.below(wide))) } }));
            }
        }
        // Rings, one or several, alike or not, tied to the head or not.
        4 => {
            let rings = 1 + random.below(4);
            let size = 2 + random.below(5);
            let odd = random.chance(3);
            let how = random.below(4);
            for ring in 0..rings {
                let size = size + usize::from(odd && ring == 0);
                for at in 0..size {
                    when.push(read(
                        "p/link",
                        "entity:",
                        v(format!("r{ring}x{at}")),
                        v(format!("r{ring}x{}", (at + 1) % size)),
                        how,
                    ));
                }
                if random.chance(2) || rings == 1 {
                    when.push(read(
                        "p/link",
                        "entity:",
                        var("this"),
                        v(format!("r{ring}x0")),
                        how,
                    ));
                }
                if random.chance(5) {
                    when.push(read(
                        "p/a",
                        "natural:",
                        v(format!("r{ring}x{}", random.below(size))),
                        var("x"),
                        how,
                    ));
                }
            }
        }
        // The issue's rule, short.
        _ => {
            let count = 1 + random.below(75);
            let quotient = random.chance(2);
            for at in 0..count {
                when.push(read("p/a", "natural:", var("this"), v(format!("w{at}")), 1));
                when.push(match quotient {
                    true => json!({ "assert": "math/quotient", "where": { "of": var("x"), "by": var(&format!("w{at}")), "is": var(&format!("z{at}")) } }),
                    false => json!({ "assert": "math/sum", "where": { "of": var("x"), "with": var(&format!("w{at}")), "is": var(&format!("z{at}")) } }),
                });
            }
            if random.chance(2) {
                when.push(json!({ "assert": "<", "where": { "of": var("z0"), "with": var(&format!("w{}", random.below(count))) } }));
            }
        }
    }
    (when, unless)
}

/// Every variable but `this` and `x` under another name, wherever it stands.
fn renamed(value: &Value, names: &mut BTreeMap<String, String>, random: &mut Random) -> Value {
    match value {
        Value::Object(map) if map.len() == 1 && map.contains_key("?") => {
            match map["?"]["name"].as_str() {
                Some(name) if name != "this" && name != "x" => {
                    let at = names.len();
                    let drawn = random.below(1000);
                    var(names
                        .entry(name.to_string())
                        .or_insert_with(|| format!("k{drawn}q{at}")))
                }
                _ => value.clone(),
            }
        }
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| (key.clone(), renamed(value, names, random)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|value| renamed(value, names, random))
                .collect(),
        ),
        value => value.clone(),
    }
}

thread_local! { static CASE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
fn case() -> usize {
    CASE.with(|at| at.get())
}

fn line(spelled: &Value) -> String {
    let rule = match compiled(spelled) {
        Ok(rule) => rule,
        Err(error) => {
            if std::env::var("PLANS_WHY").is_ok() {
                println!("ZE {}", error.chars().take(230).collect::<String>());
            }
            return "refused".into();
        }
    };
    let mut scopes = vec![dialog_query::Environment::new(); 3];
    scopes[1].add("this");
    scopes[2].add("x");
    let plans: Vec<String> = scopes
        .iter()
        .map(|scope| {
            let plan = rule.plan(scope);
            let steps: Vec<String> = plan
                .steps
                .iter()
                .map(|step| words(&format!("{step:?}")))
                .collect();
            if let Ok(at) = std::env::var("PLANS_SHOW") {
                if case() == at.parse::<usize>().unwrap() {
                    println!("ZX {} {spelled}", plan.cost);
                    for premise in rule.analysis().premises() {
                        println!("ZP {premise}");
                    }
                    for step in &plan.steps {
                        println!("ZW {} {}", step.cost(), words(&format!("{step:?}")));
                    }
                }
            }
            format!(
                "{:x}/{}/{}",
                hash(&steps.join("|")),
                plan.steps.len(),
                plan.cost
            )
        })
        .collect();
    let body: String = rule
        .encode()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{} {:x} {}", rule.this(), hash(&body), plans.join(" "))
}

#[test]
fn it_writes_the_plans_of_random_rules() {
    use std::io::Write as _;
    let mut out = std::io::BufWriter::new(
        std::fs::File::create(std::env::var("PLANS_OUT").unwrap_or("/dev/null".into())).unwrap(),
    );
    let mut random = Random(0x2249);
    let (mut apart, mut asked, mut slow) = (0, 0, Vec::new());
    for case in 0..std::env::var("PLANS_CASES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(12_000)
    {
        CASE.with(|at| at.set(case));
        // Of the generator above: small rules with slots and layers.
        let (kind, first, second) = if case % 3 == 0 {
            let rule = generate(&mut random);
            (
                "small".to_string(),
                spell(&rule, &mut random),
                spell(&rule, &mut random),
            )
        } else {
            let shape = match case % 60 {
                1 | 31 => 1,
                5 | 25 | 35 => 6,
                2 => 3,
                4 => 5,
                at => [0, 2, 0, 4][at % 4],
            };
            let (when, unless) = body(&mut random, shape);
            let write = |when: &[Value], unless: &[Value]| {
                let mut rule = json!({ "deduce": { "with": { "x": { "the": "log/x", "as": "natural:" } } }, "when": when });
                if !unless.is_empty() {
                    rule["unless"] = unless.to_vec().into();
                }
                rule
            };
            let first = write(&when, &unless);
            let (mut again, mut names) = (when.clone(), BTreeMap::new());
            random.shuffle(&mut again);
            let second = renamed(&write(&again, &unless), &mut names, &mut random);
            (format!("shape{shape}"), first, second)
        };
        let start = std::time::Instant::now();
        let (one, other) = (line(&first), line(&second));
        if start.elapsed().as_millis() > 1500 {
            slow.push(format!("{case} {kind} {:?}", start.elapsed()));
        }
        let same = one.split(' ').take(2).eq(other.split(' ').take(2));
        asked += 1;
        // Of the plans with nothing and with the subject bound: `x`, bound for
        // the third, is another variable in a rule written with other names.
        let costs = |line: &str| -> Vec<String> {
            line.split(' ')
                .skip(2)
                .take(2)
                .filter_map(|plan| Some(plan.rsplit('/').next()?.to_string()))
                .collect()
        };
        if same && costs(&one) != costs(&other) {
            println!(
                "COST {case} {kind}: {:?} and {:?}",
                costs(&one),
                costs(&other)
            );
        }
        if !same {
            apart += 1;
            if apart < 20 {
                println!("ZD apart {case} {kind}: {one} / {other}\n{first}");
            }
        }
        writeln!(out, "{case} {kind} {one}\n{case} {kind}' {other}").unwrap();
    }
    let (when, unless) = {
        let count = 90;
        let mut when = vec![read("p/head", "natural:", var("this"), var("x"), 3)];
        for at in 0..count {
            when.push(read(
                "p/a",
                "natural:",
                var("this"),
                var(&format!("w{at}")),
                1,
            ));
            when.push(json!({ "assert": "math/quotient", "where": { "of": var("x"), "by": var(&format!("w{at}")), "is": var(&format!("z{at}")) } }));
        }
        (when, Vec::<Value>::new())
    };
    let _ = unless;
    let start = std::time::Instant::now();
    let line = line(
        &json!({ "deduce": { "with": { "x": { "the": "log/x", "as": "natural:" } } }, "when": when }),
    );
    println!("ZDQ 90 quotients {:?} {line}", start.elapsed());
    println!("ZDT {apart} apart of {asked}; slow {slow:?}");
}
