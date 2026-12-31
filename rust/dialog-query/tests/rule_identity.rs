//! A rule's identity against an isomorphism oracle of its own, over
//! small random rules: layers, fields reading in each other's layers,
//! fields of one attribute, alike branches, slots, fields and variables
//! named alike or like the canonical names, two head fields of one
//! attribute, premises under `unless`, attribute premises (a relation
//! that is a variable, a layer that is one), optional fields and premises
//! written twice.
//!
//! Every rule is written several ways, its variables, fields and slots
//! renamed and its premises reordered, and every way gives one identity
//! and one body. Two rules share an identity exactly when the oracle,
//! which tries every naming of their variables, finds them one rule.
//! A few rules too large for it, of many alike fields that hold two variables
//! each, are checked beside them.
//! Every rule that compiles has a body that decodes to the rule of its
//! identity and its body, and runs the premises that rule runs.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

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
fn compile(spelled: &Value) -> Result<(String, String), String> {
    let rule = compiled(spelled)?;
    Ok((rule.this().to_string(), format!("{:?}", rule.stored())))
}

/// `spelled` compiled, or the error compiling it gives.
fn compiled(spelled: &Value) -> Result<DeductiveRule, String> {
    let descriptor: DeductiveRuleDescriptor =
        serde_json::from_value(spelled.clone()).map_err(|error| error.to_string())?;
    descriptor.compile().map_err(|error| format!("{error:?}"))
}

/// A rule that compiles is stored as the rule it is: the value a branch keeps
/// of it is read back as the rule of its identity and of that value.
fn assert_stored(case: usize, spelled: &Value) {
    let rule = compiled(spelled).unwrap_or_else(|error| panic!("case {case}: {error}"));
    let restored = DeductiveRule::restore(&rule.stored())
        .unwrap_or_else(|error| panic!("case {case}: it is read back: {error}\n{spelled}"));
    assert_eq!(
        restored.this(),
        rule.this(),
        "case {case}: it is read back as the rule of its identity\n{spelled}"
    );
    assert_eq!(
        restored.stored(),
        rule.stored(),
        "case {case}: it is read back as the value it is stored as\n{spelled}"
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
/// set of its fields as attribute, value and layer (an attribute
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
    reduce(&mut premises, &rule.heads);
    // A concept holds where each fact it reads does, so each is a premise of
    // its own; what an `unless` reads is not there together.
    let mut apart: Vec<Read2> = Vec::new();
    for (negated, this, relation, mut fields) in premises {
        if negated || relation.is_some() {
            apart.push((negated, this, relation, fields));
            continue;
        }
        let mut layers = BTreeMap::new();
        for (_, _, layer) in &mut fields {
            if let Meant::Local(at) = *layer {
                *layer = Meant::Variable(*layers.entry(at).or_insert_with(&mut fresh));
            }
        }
        apart.extend(
            fields
                .into_iter()
                .map(|field| (false, this, None, vec![field])),
        );
    }
    let mut premises = apart;
    let uses = reduce(&mut premises, &rule.heads);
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
                fields.dedup();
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

/// A variable read once is a blank, a premise twice is the premise
/// once, a field read twice as one value in one layer is read once, and an optional field whose value is a blank reads nothing,
/// so it is not read; dropping a repeat or a field can leave a
/// variable read once, so the three go on until none changes anything.
///
/// How often each variable is then read, each of `heads` once more.
fn reduce(premises: &mut Vec<Read2>, heads: &[usize]) -> BTreeMap<usize, usize> {
    loop {
        for (_, _, _, fields) in premises.iter_mut() {
            fields.retain(|(attribute, value, _)| *attribute < OPTIONAL || *value != Meant::Blank);
            fields.sort();
            fields.dedup();
            relocal(fields);
            fields.sort();
        }
        // A premise all of whose fields are left out reads nothing.
        premises.retain(|(_, _, _, fields)| !fields.is_empty());
        premises.sort();
        premises.dedup();
        // How often each variable occurs, each head field's once more.
        let mut uses: BTreeMap<usize, usize> = BTreeMap::new();
        for head in heads {
            uses.insert(*head, 1);
        }
        for (_, this, relation, fields) in premises.iter() {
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
        for (_, this, relation, fields) in premises.iter_mut() {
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
            return uses;
        }
    }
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
#[dialog_common::test]
fn it_gives_one_identity_to_a_rule_and_none_other() {
    let mut random = Random(SEED);
    let mut identities: BTreeMap<String, String> = BTreeMap::new();
    let mut forms: BTreeMap<String, (String, Value)> = BTreeMap::new();
    let mut compiled = 0;
    let mut named = 0;
    for case in 0..RULES {
        let rule = generate(&mut random);
        let first = spell(&rule, &mut random);
        let given = compile(&first);
        let mut reads = rule
            .premises
            .iter()
            .filter_map(|read| read.attribute.as_ref());
        named += usize::from(given.is_ok() && reads.any(|read| read.relation.is_none()));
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
        named > RULES / 50,
        "{named} rules read a relation by its name in an attribute premise"
    );
    assert!(
        identities.len() < compiled,
        "{} rules apart among {compiled}: none met again",
        identities.len()
    );
}

/// What each of the alike fields of [`steps`] holds two variables in.
#[derive(Clone, Copy, Debug)]
enum Holds {
    /// A pair it is bound to.
    Pair,
    /// Its value and its entry's key.
    Key,
    /// Its value and the layer it is read in.
    Layer,
}

/// A rule that reads one concept of as many alike fields as `next` has
/// numbers: the field `at` holds the variable `at` and the one `next` gives,
/// as `holds` says. Every variable is read once more, all alike. The names,
/// and the order of the fields and the premises, are drawn.
fn steps(next: &[usize], holds: Holds, random: &mut Random) -> Value {
    let count = next.len();
    let numbered = |letter: char, random: &mut Random| -> Vec<String> {
        let mut names: Vec<String> = (0..count).map(|at| format!("{letter}{at:02}")).collect();
        random.shuffle(&mut names);
        names
    };
    let variables = numbered('v', random);
    let fields = numbered('f', random);
    let slots = numbered('s', random);
    let mut with = serde_json::Map::new();
    let mut bound = serde_json::Map::new();
    bound.insert("this".into(), var("this"));
    for (at, next) in next.iter().enumerate() {
        let (one, other) = (var(&variables[at]), var(&variables[*next]));
        let mut descriptor = json!({ "the": "log/to", "cardinality": "many" });
        match holds {
            Holds::Pair => {
                bound.insert(
                    fields[at].clone(),
                    json!({ "match": { "tuple": [one, other] } }),
                );
            }
            Holds::Key => {
                descriptor = json!({ "the": { "domain": "log.to", "keyed": "dictionary" } });
                bound.insert(fields[at].clone(), one);
                bound.insert(format!("{}/key", fields[at]), other);
            }
            Holds::Layer => {
                descriptor["as"] = "entity:".into();
                descriptor["in"] = var(&slots[at]);
                bound.insert(fields[at].clone(), one);
                bound.insert(slots[at].clone(), other);
            }
        }
        with.insert(fields[at].clone(), descriptor);
    }
    let mut when = vec![
        json!({ "assert": { "with": with }, "where": bound }),
        json!({
            "assert": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
            "where": { "this": var("this"), "x": var("x") }
        }),
    ];
    when.extend(variables.iter().map(|name| {
        json!({
            "assert": { "the": { "symbol:": "log/kept" }, "cardinality": "many" },
            "where": { "of": {"?": {}}, "is": var(name) }
        })
    }));
    random.shuffle(&mut when);
    json!({
        "deduce": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
        "when": when
    })
}

/// Alike fields of one concept that hold two variables each say which two
/// belong together: a ring of twelve is one rule however it is written, and
/// two rings of six are another. Slot by slot the two read alike.
#[dialog_common::test]
fn it_tells_alike_fields_apart_by_what_each_holds_together() {
    let mut random = Random(SEED);
    let ring: Vec<usize> = (0..12).map(|at| (at + 1) % 12).collect();
    let rings: Vec<usize> = (0..12).map(|at| at / 6 * 6 + (at + 1) % 6).collect();
    for (case, holds) in [Holds::Pair, Holds::Key, Holds::Layer]
        .into_iter()
        .enumerate()
    {
        let [one, two] = [&ring, &rings].map(|next| {
            let mut written = BTreeMap::new();
            for _ in 0..6 {
                let spelled = steps(next, holds, &mut random);
                assert_stored(case, &spelled);
                let (identity, body) =
                    compile(&spelled).unwrap_or_else(|error| panic!("{holds:?}: {error}"));
                written.insert(identity, body);
            }
            assert_eq!(written.len(), 1, "{holds:?}: one rule, several identities");
            written
        });
        assert_ne!(one, two, "{holds:?}: two rules, one identity");
    }
}
