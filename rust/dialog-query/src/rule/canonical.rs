//! The canonical spelling of a rule.
//!
//! Two authors writing the same rule name its variables differently,
//! including the head's fields, and list its premises in a different
//! order. A rule's identity is a hash of the rule, and everything
//! keyed by that identity (the entity its facts are stored under, the
//! plan cache, the body memo) should treat those two spellings as one
//! rule. So a rule compiles with a canonical spelling beside the one
//! it was given: every variable but `this` is renamed by a labeling
//! that depends only on the rule's structure, the head's fields are
//! re-keyed by the same labeling, and the premises are sorted by their
//! encoding under it.
//!
//! The head's fields are variables like any other: a field name is
//! only what ties a body variable to an attribute, and a concept's
//! identity already ignores it. A premise's fields are the same: the
//! identity reads each concept premise with its fields named by what
//! they read, in the order of their encoding, rather than as the author
//! named them. What pins a head variable is the
//! attribute it derives, which the labeling sees as one more place
//! the variable occurs. `this` is the entity slot of every head triple
//! and stays `this`.
//!
//! The labeling is colour refinement followed by individualisation:
//! each variable starts with a colour summarising where it occurs
//! (which premise shape, under which parameter), and the colours are
//! refined by the colours of the variables each occurrence sits
//! beside until the partition stops splitting. Variables that still
//! share a colour are interchangeable as far as refinement can tell;
//! each is tried first in turn, refined again, and the spelling with
//! the smallest encoding wins. The search is exhaustive up to a bound
//! on its leaves, so the result is the same for every spelling of a
//! rule within that bound, and deterministic for a given spelling
//! beyond it.
//!
//! The rule evaluates under a working spelling that keeps the head's
//! field names as given, since a caller's query binds the head by
//! those names, and renames only the body's locals. Its identity
//! hashes the canonical spelling.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::iter;
use std::mem;

use crate::attribute::The;
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::ConceptQuery;
use crate::corpus::Value;
use crate::error::TypeError;
use crate::negation::Negation;
use crate::pattern::{self, Pattern};
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::reduce::ReduceSpec;
use crate::rule::deductive::rename::{
    Rename, blank_premises, rename_premises, rename_term, variables,
};
use crate::rule::reference;
use crate::rule::write::{Polarity, Write, Writes};
use crate::term::Term;
use crate::types::Any;

/// The most leaves the tie-breaking search visits. A search that would
/// visit more finds no canonical labelling: the best spelling among the
/// leaves it did visit depends on the order it visited them in, which
/// is the order of the given names.
pub const SEARCH_BOUND: usize = 1024;

/// The placeholder every variable is renamed to when a premise's
/// shape is taken, so the shape says where variables occur but not
/// which.
const HOLE: &str = "?";

/// What canonical names start with.
const PREFIX: &str = "~";

/// A rule respelled.
#[derive(Debug, Clone)]
pub(crate) struct Canonical {
    /// The working spelling: the body's locals renamed, the head's
    /// field names kept, the premises in their given order.
    pub premises: Vec<Premise>,
    /// The reduce clause under the working spelling, keyed by the
    /// given head field, in head-field order.
    pub reduce: Vec<(String, ReduceSpec)>,
    /// The canonical spelling, which the identity hashes.
    pub identity: Identity,
}

/// A rule in its canonical spelling.
///
/// A rule's head is its set of writes, renamed and sorted, and the
/// identity hashes them (see [`canonicalize_writes`]). A rule folding a
/// relation (an engine's selecting rule, which no author writes) keeps
/// the concept it concludes and its folds, and has no writes.
#[derive(Debug, Clone, PartialEq)]
pub struct Identity {
    /// The writes, renamed, each list sorted by its encoding; `None` for
    /// a folding rule.
    pub writes: Option<Writes>,
    /// A folding rule's head, its fields re-keyed by the labeling; `None`
    /// for a rule whose head is its writes.
    pub conclusion: Option<ConceptDescriptor>,
    /// The premises renamed and sorted.
    pub premises: Vec<Premise>,
    /// The reduce clause re-keyed and renamed, in canonical field
    /// order.
    pub reduce: Vec<(String, ReduceSpec)>,
}

/// One place a variable may occur: a premise, a reduce entry or a
/// head field, with the variables it names under their keys.
///
/// It is what [`labelling`] reads. Anything that names variables apart
/// from their spelling may give it atoms of its own, as the notation's
/// stored definitions do.
#[derive(Debug, Clone)]
pub struct Atom {
    /// The atom with every variable replaced by the hole, encoded.
    pub shape: Vec<u8>,
    /// The variables it names, by key, in key order.
    pub slots: Vec<(String, String)>,
}

/// What the labeling works over: the rule's parts, the variables to
/// label, and the head's fields with their key operands.
struct Rule<'a> {
    conclusion: &'a ConceptDescriptor,
    premises: &'a [Premise],
    reduce: &'a [(String, ReduceSpec)],
    /// Every variable the labeling names, in name order.
    locals: Vec<String>,
    /// Each head field's variable, with its key operand when the
    /// field is a keyed collection.
    fields: Vec<(String, Option<String>)>,
    atoms: Vec<Atom>,
    /// For each premise, the classes of the names it was re-keyed to
    /// when two of them share one (see [`rekey`]); none past the last
    /// such premise, and empty when there is none.
    classes: Vec<Option<Rename>>,
}

/// Refuses a head field named `this`: the entity is `this` in every rule
/// and is never renamed, so a field of that name would be the entity.
/// Asked by [`canonicalize`], and as a rule compiles whose spelling is
/// deferred, so such a rule is refused as every other is.
pub(crate) fn reserved(conclusion: &ConceptDescriptor) -> Result<(), TypeError> {
    match conclusion.with().keys().find(|name| *name == "this") {
        Some(field) => Err(TypeError::ReservedField {
            field: field.to_string(),
        }),
        None => Ok(()),
    }
}

/// The canonical spelling of a rule concluding `conclusion` from
/// `premises` and `reduce`. Every premise a rule compiles with has a
/// wire form, a direct attribute read included (`rule::invariants` pins
/// it over every position and kind), so a premise without one is refused
/// rather than leaving the rule without a spelling.
pub(crate) fn canonicalize(
    conclusion: &ConceptDescriptor,
    premises: &[Premise],
    reduce: &[(String, ReduceSpec)],
) -> Result<Canonical, TypeError> {
    reserved(conclusion)?;
    // A body variable used once matches what a blank matches and binds
    // nothing anything else reads, so it is spelled as one. Most rules
    // have none, and keep their premises and their variables as given.
    let named = variables(premises);
    let once = once_used(conclusion, premises, reduce, &named);
    let blanked;
    let (premises, named) = if once.is_empty() {
        (premises, named)
    } else {
        blanked = blank_premises(premises, &once)?;
        let named = variables(&blanked);
        (blanked.as_slice(), named)
    };
    let fields: Vec<(String, Option<String>)> = conclusion
        .with()
        .iter()
        .map(|(name, field)| {
            let key = match field.the() {
                The::Relation(_) => None,
                The::Collection { .. } => Some(The::key_operand(name)),
            };
            (name.to_string(), key)
        })
        .collect();

    let mut locals: BTreeSet<String> = named;
    for (_, spec) in reduce {
        if let Some(name) = spec.of.name() {
            locals.insert(name.to_string());
        }
    }
    for (name, key) in &fields {
        locals.insert(name.clone());
        if let Some(key) = key {
            locals.insert(key.clone());
        }
    }
    locals.remove("this");
    let locals: Vec<String> = locals.into_iter().collect();
    let holes: Rename = locals
        .iter()
        .map(|name| (name.clone(), HOLE.to_string()))
        .collect();

    // The identity reads the premises with their concepts' fields named
    // by what they read, and without descriptions, which are not part of
    // any identity and so must not decide the labeling either; the
    // working spelling keeps the given names and descriptions.
    let given = premises;
    let mut unnamed: Vec<Premise> = Vec::with_capacity(premises.len());
    // Left empty, and so never allocated, unless a premise has fields or
    // slots only their variables tell apart, which most rules have not.
    let mut classes: Vec<Option<Rename>> = Vec::new();
    for (at, premise) in premises.iter().enumerate() {
        let (premise, named) = self::unnamed(&without_descriptions(premise), &holes)?;
        unnamed.push(premise);
        if let Some(named) = tied(named) {
            classes.resize(at, None);
            classes.push(Some(named));
        }
    }
    let premises = unnamed.as_slice();
    let plain = conclusion.without_descriptions();
    let conclusion = &plain;

    let mut atoms = Vec::with_capacity(premises.len() + reduce.len() + fields.len());
    let holed = rename_premises(premises, &holes)?;
    for (at, (premise, shape)) in premises.iter().zip(&holed).enumerate() {
        let classes = classes.get(at).and_then(Option::as_ref);
        let shape = encode_premise(shape).ok_or_else(|| TypeError::TypeInference {
            reason: format!("a premise with no wire form: {premise}"),
        })?;
        // A variable inside a map or a list of terms occurs
        // in the premise as any other does, at its place in the
        // pattern.
        let parameters = premise.parameters();
        let mut slots = if parameters.has_shapes() {
            let addressed = parameters.addressed();
            slots(addressed.iter().map(|(key, term)| (key, *term)), &locals)
        } else {
            slots(parameters.iter(), &locals)
        };
        if let Some(classes) = classes {
            class_slots(&mut slots, classes);
        }
        atoms.push(Atom { shape, slots });
    }
    for (field, spec) in reduce {
        let shape = encode(&(
            "reduce",
            ReduceSpec {
                apply: spec.apply,
                of: rename_term(&spec.of, &holes),
                listed: spec.listed.clone(),
                by: spec.by.as_ref().map(|by| rename_term(by, &holes)),
            },
        ))?;
        let mut terms = vec![
            ("of".to_string(), spec.of.clone()),
            ("field".to_string(), Term::<Any>::var(field)),
        ];
        if let Some(by) = &spec.by {
            terms.push(("by".to_string(), by.clone()));
        }
        atoms.push(Atom {
            shape,
            slots: slots(terms.iter().map(|(key, term)| (key, term)), &locals),
        });
    }
    for ((name, key), (_, field)) in fields.iter().zip(conclusion.with().iter()) {
        // A variable layer the field writes into is one more place its
        // variable occurs, held out of the shape as every variable is.
        let layer = head_layer(field);
        let shape = match layer {
            Some(_) => encode(&("head", field.in_layer(Term::var(HOLE))))?,
            None => encode(&("head", field))?,
        };
        let mut terms = vec![("is".to_string(), Term::<Any>::var(name))];
        if let Some(key) = key {
            terms.push(("key".to_string(), Term::<Any>::var(key)));
        }
        if let Some(layer) = layer {
            terms.push(("in".to_string(), Term::<Any>::var(layer)));
        }
        atoms.push(Atom {
            shape,
            slots: slots(terms.iter().map(|(key, term)| (key, term)), &locals),
        });
    }

    let rule = Rule {
        conclusion,
        premises,
        reduce,
        locals,
        fields,
        atoms,
        classes,
    };
    let names = label(&rule)?;
    let (_, identity) = spell(&rule, &names)?;

    // The working spelling renames the locals the head does not bind,
    // under a prefix none of the head's names could be mistaken for. A
    // head field's variable layer is read by its name as the head is
    // written, so it is kept too.
    let layers: Vec<String> = rule
        .conclusion
        .with()
        .iter()
        .filter_map(|(_, field)| head_layer(field).map(str::to_string))
        .collect();
    let heads: BTreeSet<&String> = rule
        .fields
        .iter()
        .flat_map(|(name, key)| iter::once(name).chain(key.iter()))
        .chain(layers.iter())
        .collect();
    let mut prefix = String::from(PREFIX);
    while heads.iter().any(|name| {
        name.starts_with(&prefix) && name[prefix.len()..].bytes().all(|b| b.is_ascii_digit())
    }) {
        prefix.push_str(PREFIX);
    }
    let working: Rename = names
        .iter()
        .filter(|(from, _)| !heads.contains(from))
        .map(|(from, to)| (from.clone(), format!("{prefix}{}", &to[PREFIX.len()..])))
        .collect();
    let premises = rename_premises(given, &working)?;
    let reduce = rule
        .reduce
        .iter()
        .map(|(field, spec)| {
            (
                field.clone(),
                ReduceSpec {
                    apply: spec.apply,
                    of: rename_term(&spec.of, &working),
                    listed: spec.listed.clone(),
                    by: spec.by.as_ref().map(|by| rename_term(by, &working)),
                },
            )
        })
        .collect();
    Ok(Canonical {
        premises,
        reduce,
        identity,
    })
}

/// The canonical spelling of a rule making `writes` from `premises`.
///
/// Every variable is labelled, the entities of the writes as any other,
/// with one exception: the one entity of a concept's head (every write
/// about one variable, see [`Writes::subject`]) is named `this` before it
/// gets here and keeps that name, as it always had. Structure alone tells
/// it apart, so the name is canonical, and it keeps the stored spelling
/// of every rule written against a concept close to what it was. A head
/// writing about several entities names every variable `~N`. Each write
/// is one more atom
/// the labelling reads, its shape the write with its terms holed and
/// its slots the entity, value, key and layer it names. The writes are
/// a set: each list is sorted by its encoding under the labelling, and
/// a write given twice is one write, so the order they were given in is
/// no part of the identity.
///
/// The working spelling keeps every variable the writes name as it was
/// given, since an evaluation reads the head by those names, and renames
/// the body's other locals.
pub(crate) fn canonicalize_writes(
    writes: &Writes,
    premises: &[Premise],
) -> Result<Canonical, TypeError> {
    let in_head: BTreeSet<&str> = writes
        .iter()
        .flat_map(|(_, write)| write.variables())
        .collect();
    let named = variables(premises);
    let once: BTreeSet<String> = once_used_by(premises, &named)
        .into_iter()
        .filter(|name| !in_head.contains(name.as_str()))
        .collect();
    let blanked;
    let (premises, named) = if once.is_empty() {
        (premises, named)
    } else {
        blanked = blank_premises(premises, &once)?;
        let named = variables(&blanked);
        (blanked.as_slice(), named)
    };
    let mut locals: BTreeSet<String> = named;
    locals.extend(in_head.iter().map(|name| name.to_string()));
    // The one entity of a concept's head is already named `this` (see
    // `compile_writes`), and structure tells it apart from every other
    // variable: it keeps its name and is not labelled, which spares the
    // labelling a variable that occurs in nearly every premise.
    let subject = writes.subject().map(String::from);
    if subject.as_deref() == Some("this") {
        locals.remove("this");
    }
    let locals: Vec<String> = locals.into_iter().collect();
    let holes: Rename = locals
        .iter()
        .map(|name| (name.clone(), HOLE.to_string()))
        .collect();

    let given = premises;
    let mut unnamed: Vec<Premise> = Vec::with_capacity(premises.len());
    // Left empty, as in `canonicalize`, unless a premise has fields or
    // slots only their variables tell apart.
    let mut classes: Vec<Option<Rename>> = Vec::new();
    for (at, premise) in premises.iter().enumerate() {
        let (premise, named) = self::unnamed(&without_descriptions(premise), &holes)?;
        unnamed.push(premise);
        if let Some(named) = tied(named) {
            classes.resize(at, None);
            classes.push(Some(named));
        }
    }
    let premises = unnamed.as_slice();
    // Descriptions are no part of an identity; most heads hold none.
    let described = writes
        .iter()
        .any(|(_, write)| !write.attribute.description().is_empty());
    let plain: Cow<'_, Writes> = if described {
        Cow::Owned(writes.without_descriptions())
    } else {
        Cow::Borrowed(writes)
    };

    let mut atoms = Vec::with_capacity(premises.len() + plain.len());
    let holed = rename_premises(premises, &holes)?;
    for (at, (premise, shape)) in premises.iter().zip(&holed).enumerate() {
        let shape = premise_key(shape).ok_or_else(|| TypeError::TypeInference {
            reason: format!("a premise with no wire form: {premise}"),
        })?;
        let parameters = premise.parameters();
        let mut slots = if parameters.has_shapes() {
            let addressed = parameters.addressed();
            slots(addressed.iter().map(|(key, term)| (key, *term)), &locals)
        } else {
            slots(parameters.iter(), &locals)
        };
        if let Some(classes) = classes.get(at).and_then(Option::as_ref) {
            class_slots(&mut slots, classes);
        }
        atoms.push(Atom { shape, slots });
    }
    let attributes: Vec<Vec<u8>> = plain
        .iter()
        .map(|(_, write)| attribute_key(write))
        .collect::<Result<_, TypeError>>()?;
    let holed_writes = plain.map_terms(|term| rename_term(term, &holes));
    for (((polarity, write), (_, holed)), attribute) in
        plain.iter().zip(holed_writes.iter()).zip(&attributes)
    {
        let shape = write_key(polarity, attribute, holed)?;
        // A variable inside a pattern the write builds occurs at its
        // place in the pattern, as one inside a premise's does.
        let mut terms: Vec<(String, Term<Any>)> = match &write.is {
            Pattern::Term(term) => vec![
                ("of".to_string(), write.of.clone()),
                ("is".to_string(), term.clone()),
            ],
            pattern => iter::once(("of".to_string(), write.of.clone()))
                .chain(
                    pattern
                        .terms()
                        .into_iter()
                        .enumerate()
                        .map(|(place, term)| (format!("is.{place}"), term.clone())),
                )
                .collect(),
        };
        if let Some(key) = &write.key {
            terms.push(("key".to_string(), key.clone()));
        }
        if let Some(layer) = write.layer() {
            terms.push(("in".to_string(), layer.clone().into()));
        }
        if let Some(by) = write.fold.as_ref().and_then(|fold| fold.by.as_ref()) {
            terms.push(("by".to_string(), by.clone()));
        }
        atoms.push(Atom {
            shape,
            slots: slots(terms.iter().map(|(key, term)| (key, term)), &locals),
        });
    }

    let spell = |names: &Rename| -> Result<(Vec<u8>, Identity), TypeError> {
        spell_writes(&plain, &attributes, premises, &classes, names)
    };
    // Every variable is labelled alike, a head's entities among them. The
    // one entity a head of one subject is about (a concept's head) is the
    // only variable structure tells apart from every other, so its name is
    // fixed: `this`, the name such a head's entity always had. The others
    // are numbered in the labelling's order.
    let names = labelling(
        &locals,
        &atoms,
        |classes| {
            let mut index = 0usize;
            Ok::<_, TypeError>(
                classes
                    .iter()
                    .flatten()
                    .map(|local| {
                        if subject.as_deref() == Some(local.as_str()) {
                            return (local.clone(), "this".to_string());
                        }
                        let name = format!("{PREFIX}{index}");
                        index += 1;
                        (local.clone(), name)
                    })
                    .collect(),
            )
        },
        |names| spell(names).map(|(encoded, _)| encoded),
    )?
    .ok_or(TypeError::Unlabellable {
        bound: SEARCH_BOUND,
    })?;
    // The body stores its premises in the order of their keys: their
    // wire form, the entity of a concept's head named `this`, as the
    // bodies before writes did, so a rule read back plans its premises
    // as one read back before did, ties broken alike. The order is no
    // part of the identity, whose premises are a set.
    let (_, identity) = spell(&names)?;

    // The working spelling renames the locals the head does not name,
    // under a prefix none of the head's names could be mistaken for.
    let mut prefix = String::from(PREFIX);
    while in_head.iter().any(|name| {
        name.starts_with(&prefix) && name[prefix.len()..].bytes().all(|b| b.is_ascii_digit())
    }) {
        prefix.push_str(PREFIX);
    }
    let working: Rename = names
        .iter()
        .filter(|(from, _)| !in_head.contains(from.as_str()))
        .map(|(from, to)| (from.clone(), format!("{prefix}{}", &to[PREFIX.len()..])))
        .collect();
    let premises = rename_premises(given, &working)?;
    Ok(Canonical {
        premises,
        reduce: Vec::new(),
        identity,
    })
}

/// Whether `term` is a number constant: one value whatever number type
/// holds it, which its wire form tells apart.
fn numeric(term: &Term<Any>) -> bool {
    matches!(
        term,
        Term::Constant(Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_))
    )
}

/// A premise's key under the labelling of a set of writes: its encoding
/// ([`encode_premise`]), or, for a premise holding a number constant, its
/// polarity and its [reference](reference::proposition), which holds the
/// number as the value it is, so a natural, an integer and a float of
/// one number spell one rule and are labelled alike. Whether a premise
/// holds a number is the same for every spelling of it, so the two kinds
/// of key never order one rule two ways.
fn premise_key(premise: &Premise) -> Option<Vec<u8>> {
    let parameters = premise.parameters();
    let holds_number = if parameters.has_shapes() {
        parameters.leaves().any(numeric)
    } else {
        parameters.iter().any(|(_, term)| numeric(term))
    };
    if !holds_number {
        return encode_premise(premise);
    }
    let (tag, proposition) = match premise {
        Premise::Assert(proposition) => (4u8, proposition),
        Premise::Unless(negation) => (5u8, &negation.0),
    };
    let mut bytes = vec![tag];
    bytes.extend(reference::proposition(proposition)?.as_bytes());
    Some(bytes)
}

/// The part of a write's key its attribute gives: the attribute's
/// encoding, the same under every naming, so taken once per write.
fn attribute_key(write: &Write) -> Result<Vec<u8>, TypeError> {
    // A variable layer is a slot of the write, keyed with its terms.
    match write.layer() {
        Some(Term::Variable { .. }) => encode(&write.attribute.clone().in_layer(Term::var(HOLE))),
        _ => encode(&write.attribute),
    }
}

/// A write's key under the labelling: its polarity, its attribute's key
/// ([`attribute_key`]), whether it is optional, and each of its terms (a
/// variable by its name, a constant by its encoding, a number by its
/// reference, as a premise's key holds it by value). Each part is
/// prefixed by its length, so no two writes share a key.
fn write_key(polarity: Polarity, attribute: &[u8], write: &Write) -> Result<Vec<u8>, TypeError> {
    fn part(bytes: &mut Vec<u8>, part: &[u8]) {
        bytes.extend_from_slice(&(part.len() as u64).to_be_bytes());
        bytes.extend_from_slice(part);
    }
    fn term(bytes: &mut Vec<u8>, term: Option<&Term<Any>>) -> Result<(), TypeError> {
        match term {
            None => bytes.push(0),
            Some(Term::Variable { name: None, .. }) => bytes.push(1),
            Some(Term::Variable {
                name: Some(name), ..
            }) => {
                bytes.push(2);
                part(bytes, name.as_bytes());
            }
            Some(constant @ Term::Constant(value)) if numeric(constant) => {
                bytes.push(3);
                part(bytes, value.reference().as_bytes());
            }
            Some(Term::Constant(value)) => {
                bytes.push(4);
                part(bytes, &encode(value)?);
            }
        }
        Ok(())
    }
    let mut bytes = Vec::with_capacity(attribute.len() + 64);
    part(&mut bytes, polarity_name(polarity).as_bytes());
    part(&mut bytes, attribute);
    bytes.push(u8::from(write.optional));
    term(&mut bytes, Some(&write.of))?;
    match &write.is {
        Pattern::Term(is) => term(&mut bytes, Some(is))?,
        // A pattern by its reference, which holds each variable by its
        // name and each number as the value it is, and is one however
        // its map's entries were given.
        pattern => {
            bytes.push(5);
            let reference =
                reference::pattern_reference(pattern).ok_or_else(|| TypeError::TypeInference {
                    reason: format!("a write's pattern with no reference: {pattern}"),
                })?;
            part(&mut bytes, reference.as_bytes());
        }
    }
    term(&mut bytes, write.key.as_ref())?;
    if let Some(layer @ Term::Variable { .. }) = write.layer() {
        term(&mut bytes, Some(&Term::<Any>::from(layer.clone())))?;
    }
    // A fold, after every part a write that folds nothing has, so such
    // a write keeps the key it had.
    if let Some(fold) = &write.fold {
        bytes.push(6);
        part(&mut bytes, fold.apply.to_string().as_bytes());
        term(&mut bytes, fold.by.as_ref())?;
    }
    Ok(bytes)
}

/// How a write's polarity is spelled in its atom and its reference.
pub(crate) fn polarity_name(polarity: Polarity) -> &'static str {
    match polarity {
        Polarity::Assert => "assert",
        Polarity::Retract => "retract",
    }
}

/// The writes and premises under `names`: each list of writes and the
/// premises sorted by their encoding, a write given twice kept once, and
/// the whole encoded for comparison.
fn spell_writes(
    writes: &Writes,
    attributes: &[Vec<u8>],
    premises: &[Premise],
    classes: &[Option<Rename>],
    names: &Rename,
) -> Result<(Vec<u8>, Identity), TypeError> {
    let renamed = writes.map_terms(|term| rename_term(term, names));
    // `attributes` holds the retractions' keys first, as `Writes::iter`
    // lists them.
    let (retracted, asserted) = attributes.split_at(writes.retract.len());
    // Each list is sorted beside its keys rather than as pairs: pairs
    // are taken apart again by collecting them into the smaller items in
    // place, which shrinks the buffer with a reallocation, per list and
    // per spelling, and the labelling spells a rule once per candidate
    // naming.
    let sorted = |polarity: Polarity,
                  mut list: Vec<Write>,
                  attributes: &[Vec<u8>]|
     -> Result<(Vec<Vec<u8>>, Vec<Write>), TypeError> {
        let mut keys = Vec::with_capacity(list.len());
        for (write, attribute) in list.iter().zip(attributes) {
            keys.push(write_key(polarity, attribute, write)?);
        }
        sort_in_step(&mut keys, &mut list);
        dedup_in_step(&mut keys, &mut list);
        Ok((keys, list))
    };
    let (assert_keys, assert) = sorted(Polarity::Assert, renamed.assert, asserted)?;
    let (retract_keys, retract) = sorted(Polarity::Retract, renamed.retract, retracted)?;
    let mut premises = rename_premises(premises, names)?;
    // Fields and slots only their variables told apart are told apart now
    // that the variables are named, as `spell` tells them apart.
    for (at, classes) in classes.iter().enumerate() {
        if let (Some(classes), Some(premise)) = (classes, premises.get_mut(at)) {
            *premise = rekey_premise(premise, &Term::clone, classes)?.0;
        }
    }
    let mut keys = Vec::with_capacity(premises.len());
    for premise in &premises {
        keys.push(
            premise_key(premise).ok_or_else(|| TypeError::TypeInference {
                reason: "a premise that encoded stopped encoding under other names".to_string(),
            })?,
        );
    }
    sort_in_step(&mut keys, &mut premises);
    let mut encoded = Vec::with_capacity(
        assert_keys
            .iter()
            .chain(&retract_keys)
            .chain(&keys)
            .map(|key| key.len() + 1 + size_of::<u64>())
            .sum(),
    );
    for (tag, list) in [(0u8, &assert_keys), (1u8, &retract_keys), (2u8, &keys)] {
        for key in list {
            encoded.push(tag);
            encoded.extend_from_slice(&(key.len() as u64).to_be_bytes());
            encoded.extend_from_slice(key);
        }
    }
    Ok((
        encoded,
        Identity {
            conclusion: None,
            writes: Some(Writes { assert, retract }),
            premises,
            reduce: Vec::new(),
        },
    ))
}

/// Sort `items` by `keys`, the key of each item at its index, moving
/// both alike; equal keys keep their order. A short list, as nearly
/// every rule's writes and premises are, is sorted in place; a longer
/// one is sorted as pairs and taken apart into lists of its length.
fn sort_in_step<T>(keys: &mut Vec<Vec<u8>>, items: &mut Vec<T>) {
    debug_assert_eq!(keys.len(), items.len());
    if keys.len() <= 32 {
        for at in 1..keys.len() {
            let mut to = at;
            while to > 0 && keys[to - 1] > keys[to] {
                keys.swap(to - 1, to);
                items.swap(to - 1, to);
                to -= 1;
            }
        }
        return;
    }
    let mut pairs: Vec<(Vec<u8>, T)> = mem::take(keys).into_iter().zip(mem::take(items)).collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    keys.reserve_exact(pairs.len());
    items.reserve_exact(pairs.len());
    for (key, item) in pairs {
        keys.push(key);
        items.push(item);
    }
}

/// Drop each item whose key equals the one kept before it, from sorted
/// `keys` and `items` alike, keeping the first.
fn dedup_in_step<T>(keys: &mut Vec<Vec<u8>>, items: &mut Vec<T>) {
    if keys.len() < 2 {
        return;
    }
    let mut kept = 0;
    for at in 1..keys.len() {
        if keys[at] != keys[kept] {
            kept += 1;
            keys.swap(kept, at);
            items.swap(kept, at);
        }
    }
    keys.truncate(kept + 1);
    items.truncate(kept + 1);
}

/// The variables `premises` use exactly once: in one place of one
/// premise. `named` is every variable the premises name.
fn once_used_by(premises: &[Premise], named: &BTreeSet<String>) -> BTreeSet<String> {
    let mut uses = vec![0usize; named.len()];
    let mut count = |name: &str| {
        if let Some(at) = named.iter().position(|known| known == name) {
            uses[at] += 1;
        }
    };
    for premise in premises {
        let parameters = premise.parameters();
        if parameters.has_shapes() {
            parameters
                .leaves()
                .filter_map(Term::name)
                .for_each(&mut count);
        } else {
            parameters
                .iter()
                .filter_map(|(_, term)| term.name())
                .for_each(&mut count);
        }
    }
    named
        .iter()
        .zip(uses)
        .filter(|(_, uses)| *uses == 1)
        .map(|(name, _)| name.clone())
        .collect()
}

/// The variables other than `this` that a rule concluding
/// `conclusion` uses exactly once: in one place of one premise, and
/// nowhere in the head or the reduce clause. `named` is every variable
/// the premises name; the uses are counted beside it, so a rule with
/// none used once builds nothing but the count.
pub(crate) fn once_used(
    conclusion: &ConceptDescriptor,
    premises: &[Premise],
    reduce: &[(String, ReduceSpec)],
    named: &BTreeSet<String>,
) -> BTreeSet<String> {
    let mut uses = vec![0usize; named.len()];
    let mut count = |name: &str| {
        if let Some(at) = named.iter().position(|known| known == name) {
            uses[at] += 1;
        }
    };
    for premise in premises {
        let parameters = premise.parameters();
        if parameters.has_shapes() {
            parameters
                .leaves()
                .filter_map(Term::name)
                .for_each(&mut count);
        } else {
            parameters
                .iter()
                .filter_map(|(_, term)| term.name())
                .for_each(&mut count);
        }
    }
    // The head and the reduce clause read a variable too, so one they
    // name is not used once: a head field's variable layer included.
    let in_head = |name: &str| {
        conclusion.with().iter().any(|(field, descriptor)| {
            field == name
                || (matches!(descriptor.the(), The::Collection { .. })
                    && The::is_key_operand(name, field))
                || head_layer(descriptor) == Some(name)
        })
    };
    // A fold's position is read as its value is.
    let in_reduce = |name: &str| {
        reduce.iter().any(|(_, spec)| {
            spec.of.name() == Some(name) || spec.by.as_ref().and_then(Term::name) == Some(name)
        })
    };
    named
        .iter()
        .zip(uses)
        .filter(|(name, uses)| {
            *uses == 1 && name.as_str() != "this" && !in_head(name) && !in_reduce(name)
        })
        .map(|(name, _)| name.clone())
        .collect()
}

/// The variable a head field writes into as its layer (`in: ?at`), which
/// the body binds: a variable of the rule like any other.
fn head_layer(field: &ConceptFieldDescriptor) -> Option<&str> {
    field.descriptor().layer().and_then(Term::name)
}

/// The names a labeling assigns the variables: the spelling with the
/// smallest encoding among those the search visits. A key operand is
/// named after its field, so the labeling's name for it is replaced.
fn label(rule: &Rule<'_>) -> Result<Rename, TypeError> {
    labelling(
        &rule.locals,
        &rule.atoms,
        |classes| names(classes, rule),
        |names| spell(rule, names).map(|(encoded, _)| encoded),
    )?
    .ok_or(TypeError::Unlabellable {
        bound: SEARCH_BOUND,
    })
}

/// The canonical names of `locals`, which occur in `atoms`: colour
/// refinement, then individualisation, as a rule's variables are named.
///
/// `name` gives the names a partition into classes induces, the classes
/// in colour order, and `spell` encodes the whole under a naming. Of the
/// namings the search visits, the one whose encoding is smallest wins;
/// `spell` is asked only once there are two to compare, so a structure
/// with no tie is never spelled here. Two members of a class that swap
/// without changing the spelling are interchangeable, so the search tries
/// the first and skips the other. With no local, nothing is renamed and
/// neither is asked. An error
/// either gives ends the labelling with that error.
///
/// None when the search would visit more than [`SEARCH_BOUND`] leaves:
/// the best of the leaves visited would depend on the given names, so
/// there is no canonical labelling to give.
pub fn labelling<E>(
    locals: &[String],
    atoms: &[Atom],
    mut name: impl FnMut(&[Vec<String>]) -> Result<BTreeMap<String, String>, E>,
    mut spell: impl FnMut(&BTreeMap<String, String>) -> Result<Vec<u8>, E>,
) -> Result<Option<BTreeMap<String, String>>, E> {
    if locals.is_empty() {
        return Ok(Some(Rename::new()));
    }
    let colours = refine(initial(locals, atoms), locals, atoms);
    let mut best: Option<(Option<Vec<u8>>, Rename)> = None;
    let mut leaves = 0usize;
    let mut walk = Walk {
        locals,
        atoms,
        name: &mut name,
        spell: &mut spell,
        best: &mut best,
        leaves: &mut leaves,
        base: None,
        truncated: false,
        swaps: Vec::new(),
        apart: BTreeSet::new(),
    };
    search(colours, &mut walk)?;
    if walk.truncated {
        return Ok(None);
    }
    Ok(Some(best.map(|(_, names)| names).unwrap_or_default()))
}

/// What the search carries down: the variables and atoms it labels,
/// the caller's naming and spelling, the best spelling found so far,
/// how many leaves it has visited, the spelling under the given order
/// that swaps are compared with, once asked for, and whether it left a
/// branch unvisited.
struct Walk<'w, N, S> {
    locals: &'w [String],
    atoms: &'w [Atom],
    name: &'w mut N,
    spell: &'w mut S,
    best: &'w mut Option<(Option<Vec<u8>>, Rename)>,
    leaves: &'w mut usize,
    base: Option<Vec<u8>>,
    truncated: bool,
    /// The classes of interchangeable variables, by place in `locals`,
    /// each pointing toward its representative: empty until a swap is
    /// first asked about.
    swaps: Vec<usize>,
    /// Pairs of representatives whose swap changes the spelling.
    apart: BTreeSet<(usize, usize)>,
}

/// Individualise and refine: at a leaf every variable has its own
/// colour and the spelling it induces is a candidate; elsewhere the
/// first shared colour class is split by trying each member first,
/// but for a member that swaps with one already tried without changing
/// the spelling, whose branch spells as that one's does.
fn search<E, N, S>(colours: BTreeMap<String, Vec<u8>>, walk: &mut Walk<'_, N, S>) -> Result<(), E>
where
    N: FnMut(&[Vec<String>]) -> Result<Rename, E>,
    S: FnMut(&Rename) -> Result<Vec<u8>, E>,
{
    if *walk.leaves >= SEARCH_BOUND {
        walk.truncated = true;
        return Ok(());
    }
    let classes = classes(&colours, walk.locals);
    match classes.iter().find(|members| members.len() > 1) {
        None => {
            *walk.leaves += 1;
            let names = (walk.name)(&classes)?;
            // The first leaf needs no encoding until a second leaf is
            // compared with it: a rule with no tie is spelled once.
            match walk.best.as_mut() {
                None => *walk.best = Some((None, names)),
                Some((known, best)) => {
                    let known = match known {
                        Some(known) => known,
                        None => known.insert((walk.spell)(best)?),
                    };
                    let encoded = (walk.spell)(&names)?;
                    if encoded < *known {
                        *walk.best = Some((Some(encoded), names));
                    }
                }
            }
        }
        Some(tied) => {
            let mut tried: Vec<&String> = Vec::with_capacity(tied.len());
            for member in tied {
                if *walk.leaves >= SEARCH_BOUND {
                    walk.truncated = true;
                    break;
                }
                let mut swaps = false;
                for other in &tried {
                    if swappable(other, member, walk)? {
                        swaps = true;
                        break;
                    }
                }
                if swaps {
                    continue;
                }
                let mut split = colours.clone();
                let Some(colour) = split.get_mut(member) else {
                    continue;
                };
                *colour = hash(&[b"!", colour.as_slice()]);
                let refined = refine(split, walk.locals, walk.atoms);
                search(refined, walk)?;
                tried.push(member);
            }
        }
    }
    Ok(())
}

/// Whether swapping `one` and `other` leaves the whole spelled as it
/// was: then the swap is a symmetry of the whole, which fixes every
/// other variable, those individualised on the way here among them, so
/// the branch that tries `other` first spells, leaf for leaf, as the
/// one that tries `one` first does.
fn swappable<E, N, S>(one: &str, other: &str, walk: &mut Walk<'_, N, S>) -> Result<bool, E>
where
    N: FnMut(&[Vec<String>]) -> Result<Rename, E>,
    S: FnMut(&Rename) -> Result<Vec<u8>, E>,
{
    let alone = |swap: bool| -> Vec<Vec<String>> {
        walk.locals
            .iter()
            .map(|local| {
                let local = match local.as_str() {
                    name if swap && name == one => other,
                    name if swap && name == other => one,
                    name => name,
                };
                vec![local.to_string()]
            })
            .collect()
    };
    // Swaps compose: two variables each interchangeable with a third are
    // interchangeable with each other, so a class of them is checked once
    // per member, not once per pair at every level of the search.
    let at = |name: &str| walk.locals.iter().position(|local| local == name);
    let (Some(one_at), Some(other_at)) = (at(one), at(other)) else {
        return Ok(false);
    };
    if walk.swaps.is_empty() {
        walk.swaps = (0..walk.locals.len()).collect();
    }
    let (one_root, other_root) = (root(&walk.swaps, one_at), root(&walk.swaps, other_at));
    if one_root == other_root {
        return Ok(true);
    }
    if !walk
        .apart
        .insert((one_root.min(other_root), one_root.max(other_root)))
    {
        return Ok(false);
    }
    let swapped = alone(true);
    let base = match walk.base.take() {
        Some(base) => base,
        None => {
            let given = alone(false);
            (walk.spell)(&(walk.name)(&given)?)?
        }
    };
    let same = (walk.spell)(&(walk.name)(&swapped)?)? == base;
    walk.base = Some(base);
    if same {
        walk.swaps[one_root] = other_root;
    }
    Ok(same)
}

/// The representative of the class of interchangeable variables the
/// one at `at` is in.
fn root(swaps: &[usize], mut at: usize) -> usize {
    while swaps[at] != at {
        at = swaps[at];
    }
    at
}

/// Each variable's starting colour: the shapes and keys it occurs
/// under.
fn initial(locals: &[String], atoms: &[Atom]) -> BTreeMap<String, Vec<u8>> {
    locals
        .iter()
        .map(|local| {
            let mut occurrences: Vec<Vec<u8>> = atoms
                .iter()
                .flat_map(|atom| {
                    atom.slots
                        .iter()
                        .filter(|(_, name)| name == local)
                        .map(|(key, _)| hash(&[&atom.shape, key.as_bytes()]))
                })
                .collect();
            occurrences.sort();
            (local.clone(), hash_all(&occurrences))
        })
        .collect()
}

/// Refine colours by the colours of the variables each occurrence
/// sits beside, until the partition stops splitting. A colour only
/// ever folds its own history in, so classes never merge. A name an
/// atom holds that is not among `locals` is fixed, not labelled, and
/// its colour is its own name.
fn refine(
    mut colours: BTreeMap<String, Vec<u8>>,
    locals: &[String],
    atoms: &[Atom],
) -> BTreeMap<String, Vec<u8>> {
    let mut distinct = count(&colours);
    loop {
        let next: BTreeMap<String, Vec<u8>> = locals
            .iter()
            .map(|local| {
                let mut occurrences: Vec<Vec<u8>> = atoms
                    .iter()
                    .flat_map(|atom| {
                        atom.slots
                            .iter()
                            .filter(|(_, name)| name == local)
                            .map(|(key, _)| {
                                let neighbours = neighbours(atom, &colours);
                                let mut parts: Vec<&[u8]> = vec![&atom.shape, key.as_bytes()];
                                parts.extend(neighbours.iter().map(Vec::as_slice));
                                hash(&parts)
                            })
                    })
                    .collect();
                occurrences.sort();
                let own = colours.get(local).map_or(local.as_bytes(), Vec::as_slice);
                let mut parts: Vec<&[u8]> = vec![own];
                parts.extend(occurrences.iter().map(Vec::as_slice));
                (local.clone(), hash(&parts))
            })
            .collect();
        let refined = count(&next);
        colours = next;
        if refined == distinct {
            return colours;
        }
        distinct = refined;
    }
}

/// The colour of each slot of `atom`, beside its key, in the order of
/// the slots' keys. Slots under one key say nothing apart, so among
/// them the colours are in their own order, not their names': with every
/// key once, as a rule's atoms have, this is the slots' order, and a
/// rule's labelling is as it was.
fn neighbours(atom: &Atom, colours: &BTreeMap<String, Vec<u8>>) -> Vec<Vec<u8>> {
    let colour = |key: &str, other: &String| {
        let colour = colours.get(other).map_or(other.as_bytes(), Vec::as_slice);
        hash(&[key.as_bytes(), colour])
    };
    // Slots are in key order, so the slots of one key stand together:
    // the colours are made in place, one exact allocation, and each
    // key's run is put in its colours' order. With every key once
    // nothing moves.
    if atom.slots.is_sorted_by(|a, b| a.0 <= b.0) {
        let mut neighbours: Vec<Vec<u8>> = atom
            .slots
            .iter()
            .map(|(key, other)| colour(key, other))
            .collect();
        let mut start = 0;
        for run in atom.slots.chunk_by(|a, b| a.0 == b.0) {
            let end = start + run.len();
            if run.len() > 1 {
                neighbours[start..end].sort_unstable();
            }
            start = end;
        }
        return neighbours;
    }
    // Atoms given out of key order are put in it first.
    let mut neighbours: Vec<(&str, Vec<u8>)> = atom
        .slots
        .iter()
        .map(|(key, other)| (key.as_str(), colour(key, other)))
        .collect();
    neighbours.sort_by(|a, b| a.0.cmp(b.0).then_with(|| a.1.cmp(&b.1)));
    let mut ordered = Vec::with_capacity(neighbours.len());
    ordered.extend(neighbours.into_iter().map(|(_, colour)| colour));
    ordered
}

fn count(colours: &BTreeMap<String, Vec<u8>>) -> usize {
    colours.values().collect::<BTreeSet<_>>().len()
}

/// The colour classes in colour order, each listing its members in
/// name order.
fn classes(colours: &BTreeMap<String, Vec<u8>>, locals: &[String]) -> Vec<Vec<String>> {
    let mut by_colour: BTreeMap<&[u8], Vec<String>> = BTreeMap::new();
    for local in locals {
        let colour = colours.get(local).map_or(local.as_bytes(), Vec::as_slice);
        by_colour.entry(colour).or_default().push(local.clone());
    }
    by_colour.into_values().collect()
}

/// Canonical names in class order: `~0`, `~1`, ... Every variable but
/// `this` is renamed, so nothing is left for them to collide with. A
/// key operand takes its field's name with the key suffix, since the
/// head's encoding derives it from the field.
fn names(classes: &[Vec<String>], rule: &Rule<'_>) -> Result<Rename, TypeError> {
    let mut names: Rename = classes
        .iter()
        .flatten()
        .enumerate()
        .map(|(index, local)| (local.clone(), format!("{PREFIX}{index}")))
        .collect();
    for (field, key) in &rule.fields {
        if let Some(key) = key {
            let canonical = The::key_operand(canonical_name(&names, field)?);
            names.insert(key.clone(), canonical);
        }
    }
    Ok(names)
}

/// The canonical name of `name`, which every variable of a rule but
/// `this` has.
fn canonical_name<'a>(names: &'a Rename, name: &str) -> Result<&'a String, TypeError> {
    names.get(name).ok_or_else(|| TypeError::TypeInference {
        reason: format!("?{name} has no canonical name"),
    })
}

/// The rule under `names`: head re-keyed, premises renamed and sorted
/// by encoding, reduce re-keyed and renamed, and the whole encoded
/// for comparison.
fn spell(rule: &Rule<'_>, names: &Rename) -> Result<(Vec<u8>, Identity), TypeError> {
    let fields: Vec<(String, ConceptFieldDescriptor)> = rule
        .conclusion
        .with()
        .iter()
        .map(|(name, field)| {
            let field = match head_layer(field) {
                Some(layer) => field.in_layer(rename_term(&Term::var(layer), names)),
                None => field.clone(),
            };
            Ok((canonical_name(names, name)?.clone(), field))
        })
        .collect::<Result<_, TypeError>>()?;
    let conclusion = ConceptDescriptor::try_from(fields)?;
    let renamed = rename_premises(rule.premises, names)?;
    // Sized up front: collected through a `Result` the vector would grow
    // one push at a time, and every rule identity is spelled here.
    let mut keyed: Vec<(Vec<u8>, Premise)> = Vec::with_capacity(renamed.len());
    for (at, premise) in renamed.into_iter().enumerate() {
        // Fields and slots only their variables told apart are told
        // apart now that the variables are named.
        let premise = match rule.classes.get(at).and_then(Option::as_ref) {
            Some(classes) => rekey_premise(&premise, &Term::clone, classes)?.0,
            None => premise,
        };
        let key = encode_premise(&premise).ok_or_else(|| TypeError::TypeInference {
            reason: "a premise that encoded stopped encoding under other names".to_string(),
        })?;
        keyed.push((key, premise));
    }
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    let mut reduce: Vec<(String, ReduceSpec)> = rule
        .reduce
        .iter()
        .map(|(field, spec)| {
            Ok((
                canonical_name(names, field)?.clone(),
                ReduceSpec {
                    apply: spec.apply,
                    of: rename_term(&spec.of, names),
                    listed: spec.listed.clone(),
                    by: spec.by.as_ref().map(|by| rename_term(by, names)),
                },
            ))
        })
        .collect::<Result<_, TypeError>>()?;
    reduce.sort_by(|a, b| a.0.cmp(&b.0));
    let mut encoded = encode(&conclusion)?;
    let reduced = encode(&reduce)?;
    encoded.reserve(
        keyed
            .iter()
            .map(|(key, _)| size_of::<u64>() + key.len())
            .sum::<usize>()
            + reduced.len(),
    );
    for (key, _) in &keyed {
        encoded.extend_from_slice(&(key.len() as u64).to_be_bytes());
        encoded.extend_from_slice(key);
    }
    encoded.extend(reduced);
    Ok((
        encoded,
        Identity {
            writes: None,
            conclusion: Some(conclusion),
            premises: keyed.into_iter().map(|(_, premise)| premise).collect(),
            reduce,
        },
    ))
}

/// `premise` with each concept it applies re-keyed by what its fields and
/// layer slots are (see [`rekey`]), read with its variables held out, so
/// two spellings that name a premise's fields or slots differently read
/// as one. Beside it, the class of each name it gives: the names no
/// structure without variables tells apart share one.
///
/// A concept whose fields all encode apart and none of which reads in a
/// variable layer has nothing a name could order: its fields are named in
/// the order of their encodings and nothing else is read, as every rule's
/// were before layer slots, at no cost beyond it.
fn unnamed(premise: &Premise, holes: &Rename) -> Result<(Premise, Rename), TypeError> {
    let query = match premise {
        Premise::Assert(Proposition::Concept(query))
        | Premise::Unless(Negation(Proposition::Concept(query))) => query,
        other => return Ok((other.clone(), Rename::new())),
    };
    let mut fields: Vec<(Vec<u8>, &str, &ConceptFieldDescriptor)> = query
        .predicate
        .with()
        .iter()
        .map(|(name, field)| Ok((encode(field)?, name, field)))
        .collect::<Result<_, TypeError>>()?;
    fields.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    let plain = fields.windows(2).all(|pair| pair[0].0 != pair[1].0)
        && fields
            .iter()
            .all(|(_, _, field)| field.descriptor().layer().and_then(Term::name).is_none());
    if !plain {
        return rekey_premise(premise, &|term| rename_term(term, holes), &Rename::new());
    }
    let mut renamed: Vec<(String, ConceptFieldDescriptor)> = Vec::with_capacity(fields.len());
    let mut moved: Rename = Rename::new();
    for (index, (_, name, field)) in fields.iter().enumerate() {
        let key = format!("#{index}");
        moved.insert(name.to_string(), key.clone());
        moved.insert(The::key_operand(name), The::key_operand(&key));
        renamed.push((key, (*field).clone()));
    }
    let query = ConceptQuery {
        predicate: ConceptDescriptor::try_from(renamed)?,
        terms: query
            .terms
            .rekeyed(|key| moved.get(key).cloned().unwrap_or_else(|| key.to_string())),
    };
    let premise = match premise {
        Premise::Unless(_) => Premise::Unless(Negation(Proposition::Concept(query))),
        _ => Premise::Assert(Proposition::Concept(query)),
    };
    Ok((premise, Rename::new()))
}

/// [`rekey`] over the concept `premise` applies, if it applies one.
fn rekey_premise(
    premise: &Premise,
    read: &impl Fn(&Term<Any>) -> Term<Any>,
    prior: &Rename,
) -> Result<(Premise, Rename), TypeError> {
    Ok(match premise {
        Premise::Assert(Proposition::Concept(query)) => {
            let (query, classes) = rekey(query, read, prior)?;
            (Premise::Assert(Proposition::Concept(query)), classes)
        }
        Premise::Unless(Negation(Proposition::Concept(query))) => {
            let (query, classes) = rekey(query, read, prior)?;
            (
                Premise::Unless(Negation(Proposition::Concept(query))),
                classes,
            )
        }
        other => (other.clone(), Rename::new()),
    })
}

/// A field of a concept premise, as [`rekey`] orders it: its class under
/// an earlier re-keying, its descriptor's encoding with its variable
/// layer held out, what the premise binds to it and to its key, the field
/// whose parameter its layer is, when it is one (see [`Layer::Joined`]),
/// and the fields whose layer is its own parameter.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct FieldKey {
    rank: usize,
    shape: Vec<u8>,
    binding: Vec<u8>,
    key: Vec<u8>,
    joined: Vec<u8>,
    joining: Vec<Vec<u8>>,
}

/// The layer a field of a concept premise reads in, as [`rekey`] keys it.
///
/// The parameters a concept application binds, its fields, a collection
/// field's key and its layer slots, share one name space: a layer slot
/// named like a field is that field's parameter, and it is re-keyed as
/// that field's parameter, never as a slot of its own, so a field and a
/// slot never share a key.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Layer<'q> {
    /// A constant layer, or none.
    Fixed,
    /// A slot of its own, named as the author named it.
    Slot(&'q str),
    /// The parameter of the field at this place in the given order, its
    /// key's when `keyed`.
    Joined { at: usize, keyed: bool },
}

/// A layer slot of a concept premise, as [`rekey`] orders it: its class
/// under an earlier re-keying, what the premise binds it to (nothing
/// when it binds it to nothing or to a blank, which reads in any layer
/// as much as no binding does), and the keys of the fields that read in
/// it, sorted.
type SlotKey = (usize, Option<Vec<u8>>, Vec<FieldKey>);

/// `query` with its fields named `#0`, `#1`, … and its variable layers
/// (`in: ?at`, slots of the concept the author names as they name a
/// field) `#n`, `#n+1`, … after the `n` fields, each in an order set by
/// what it is rather than what it is called, and the terms bound to
/// them carried over. A slot bound to a blank is left unbound.
///
/// What a field or a slot is reads its bindings through `read`, which
/// holds the rule's variables out before they are labelled, and leaves
/// them in once they are. The slots are ordered first, each by what binds
/// it and by the fields reading in it; then the fields, each by what it
/// reads and binds, and then by the place of its slot, so the fields of
/// one slot stand together. Fields and slots that tie are interchangeable
/// as far as `read` can tell, and each takes one class, which `prior`
/// gives back to a later re-keying to order them first by.
fn rekey(
    query: &ConceptQuery,
    read: &impl Fn(&Term<Any>) -> Term<Any>,
    prior: &Rename,
) -> Result<(ConceptQuery, Rename), TypeError> {
    let rank = |key: &str| {
        prior
            .get(key)
            .and_then(|class| class.strip_prefix('#')?.parse::<usize>().ok())
            .unwrap_or(0)
    };
    let binding = |name: &str| -> Result<Vec<u8>, TypeError> {
        match query.terms.shape(name) {
            Some(shape) => {
                let reference = reference::pattern(&shape.map_terms(read)).ok_or_else(|| {
                    TypeError::TypeInference {
                        reason: format!("a pattern with no reference under {name}"),
                    }
                })?;
                let mut bytes = vec![2];
                bytes.extend(reference.as_bytes());
                Ok(bytes)
            }
            None => match query.terms.get(name) {
                Some(term) => {
                    let mut bytes = vec![1];
                    bytes.extend(encode(&read(term))?);
                    Ok(bytes)
                }
                None => Ok(vec![0]),
            },
        }
    };
    let given: Vec<(&str, &ConceptFieldDescriptor)> = query.predicate.with().iter().collect();
    // Which field's parameter a name is, the field's own or its key's.
    let parameter = |name: &str| {
        given
            .iter()
            .position(|(field, _)| *field == name)
            .map(|at| (at, false))
            .or_else(|| {
                given
                    .iter()
                    .position(|(field, descriptor)| {
                        matches!(descriptor.the(), The::Collection { .. })
                            && The::is_key_operand(name, field)
                    })
                    .map(|at| (at, true))
            })
    };
    let bound = |name: &str| query.terms.get(name).is_some_and(|term| !term.is_blank());
    let mut layers: Vec<Layer<'_>> = Vec::with_capacity(given.len());
    let mut keys: Vec<FieldKey> = Vec::with_capacity(given.len());
    for (name, field) in &given {
        let layer = match field.descriptor().layer().and_then(Term::name) {
            None => Layer::Fixed,
            Some(slot) => match parameter(slot) {
                Some((at, keyed)) => Layer::Joined { at, keyed },
                _ => Layer::Slot(slot),
            },
        };
        let shape = match layer {
            Layer::Fixed => encode(field)?,
            _ => encode(&field.in_layer(Term::var(HOLE)))?,
        };
        layers.push(layer);
        keys.push(FieldKey {
            rank: rank(name),
            shape,
            binding: binding(name)?,
            key: binding(&The::key_operand(name))?,
            ..FieldKey::default()
        });
    }
    // A field whose layer is another's parameter reads in that field's
    // value, so each is told apart by the other.
    let plain: Vec<FieldKey> = keys.clone();
    for (at, layer) in layers.iter().enumerate() {
        if let Layer::Joined { at: target, keyed } = *layer {
            let FieldKey {
                shape,
                binding,
                key,
                ..
            } = &plain[target];
            let joined = &mut keys[at].joined;
            joined.push(u8::from(keyed));
            for part in [shape, binding, key] {
                joined.extend((part.len() as u64).to_be_bytes());
                joined.extend(part);
            }
            let mut reader = plain[at].shape.clone();
            reader.extend(&plain[at].binding);
            keys[target].joining.push(reader);
        }
    }
    for key in &mut keys {
        key.joining.sort();
    }

    let mut slots: BTreeMap<&str, SlotKey> = BTreeMap::new();
    for (at, layer) in layers.iter().enumerate() {
        let Layer::Slot(slot) = *layer else {
            continue;
        };
        if !slots.contains_key(slot) {
            let binding = if bound(slot) {
                Some(binding(slot)?)
            } else {
                None
            };
            slots.insert(slot, (rank(slot), binding, Vec::new()));
        }
        if let Some((_, _, members)) = slots.get_mut(slot) {
            members.push(keys[at].clone());
        }
    }
    let mut slots: Vec<(SlotKey, &str)> = slots
        .into_iter()
        .map(|(slot, mut key)| {
            key.2.sort();
            (key, slot)
        })
        .collect();
    slots.sort_by(|a, b| a.0.cmp(&b.0));
    let place = |layer: Layer<'_>| match layer {
        Layer::Slot(slot) => slots.iter().position(|s| s.1 == slot),
        _ => None,
    };
    // The fields in order: by what each is, then by the place of its
    // slot, so the fields of one slot stand together; and a field reading
    // in another's parameter by where that field stands, so fields alike
    // pair with the fields alike they read in the same way however named.
    let mut order: Vec<usize> = (0..given.len()).collect();
    order.sort_by(|a, b| {
        keys[*a]
            .cmp(&keys[*b])
            .then_with(|| place(layers[*a]).cmp(&place(layers[*b])))
    });
    let mut standing = vec![0usize; given.len()];
    for (at, field) in order.iter().enumerate() {
        standing[*field] = at;
    }
    let target = |layer: Layer<'_>| match layer {
        Layer::Joined { at, .. } => Some(standing[at]),
        _ => None,
    };
    order.sort_by(|a, b| {
        keys[*a]
            .cmp(&keys[*b])
            .then_with(|| place(layers[*a]).cmp(&place(layers[*b])))
            .then_with(|| target(layers[*a]).cmp(&target(layers[*b])))
    });
    for (at, field) in order.iter().enumerate() {
        standing[*field] = at;
    }

    // Fields and slots each have names of their own: a slot named like a
    // field is renamed as a slot, apart from the field.
    let mut fields_moved = Rename::new();
    let mut slots_moved = Rename::new();
    let mut classes = Rename::new();
    let count = given.len();
    let mut class = 0;
    for (at, field) in order.iter().enumerate() {
        let alike = at > 0 && {
            let before = order[at - 1];
            let read = |layer: Layer<'_>| place(layer).map(|place| &slots[place].0);
            keys[before] == keys[*field] && read(layers[before]) == read(layers[*field])
        };
        if !alike {
            class = at;
        }
        let (name, _) = given[*field];
        let renamed = format!("#{at}");
        fields_moved.insert(name.to_string(), renamed.clone());
        fields_moved.insert(The::key_operand(name), The::key_operand(&renamed));
        classes.insert(renamed.clone(), format!("#{class}"));
        classes.insert(
            The::key_operand(&renamed),
            The::key_operand(&format!("#{class}")),
        );
    }
    let mut class = 0;
    for (at, (key, slot)) in slots.iter().enumerate() {
        if at == 0 || slots[at - 1].0 != *key {
            class = at;
        }
        let renamed = format!("#{}", count + at);
        slots_moved.insert(slot.to_string(), renamed.clone());
        classes.insert(renamed, format!("#{}", count + class));
    }
    let renamed: Vec<(String, ConceptFieldDescriptor)> = order
        .iter()
        .enumerate()
        .map(|(at, field)| {
            let (_, descriptor) = given[*field];
            let descriptor = match layers[*field] {
                Layer::Fixed => descriptor.clone(),
                Layer::Slot(slot) => descriptor.in_layer(Term::var(&slots_moved[slot])),
                Layer::Joined { at: target, keyed } => {
                    let renamed = format!("#{}", standing[target]);
                    let parameter = if keyed {
                        The::key_operand(&renamed)
                    } else {
                        renamed
                    };
                    descriptor.in_layer(Term::var(parameter))
                }
            };
            (format!("#{at}"), descriptor)
        })
        .collect();
    // A slot bound to a blank is left unbound. A field's parameter is
    // renamed as the field, never as a slot.
    let mut terms = query.terms.clone();
    for (key, slot) in &slots {
        if key.1.is_none() && terms.contains(slot) {
            terms.remove(slot);
        }
    }
    let terms = terms.rekeyed(|key| {
        fields_moved
            .get(key)
            .or_else(|| slots_moved.get(key))
            .cloned()
            .unwrap_or_else(|| key.to_string())
    });
    Ok((
        ConceptQuery {
            predicate: ConceptDescriptor::try_from(renamed)?,
            terms,
        },
        classes,
    ))
}

/// Fields and layer slots nothing but their variables tells apart occur
/// under one key, their class, so which of them was named first decides
/// no colour.
fn class_slots(slots: &mut [(String, String)], classes: &Rename) {
    for (key, _) in slots.iter_mut() {
        let (name, rest) = match key.split_once('.') {
            Some((name, rest)) => (name, Some(rest)),
            None => (key.as_str(), None),
        };
        if let Some(class) = classes.get(name) {
            *key = match rest {
                Some(rest) => format!("{class}.{rest}"),
                None => class.clone(),
            };
        }
    }
    slots.sort();
}

/// The classes of `classes` when two names share one, which is when a
/// labelled spelling has to re-key its premise again to tell them apart.
fn tied(classes: Rename) -> Option<Rename> {
    let distinct: BTreeSet<&String> = classes.values().collect();
    (distinct.len() < classes.len()).then_some(classes)
}

/// A premise with its concepts' descriptions dropped.
fn without_descriptions(premise: &Premise) -> Premise {
    let strip = |query: &ConceptQuery| ConceptQuery {
        predicate: query.predicate.without_descriptions(),
        terms: query.terms.clone(),
    };
    match premise {
        Premise::Assert(Proposition::Concept(query)) => {
            Premise::Assert(Proposition::Concept(strip(query)))
        }
        Premise::Unless(Negation(Proposition::Concept(query))) => {
            Premise::Unless(Negation(Proposition::Concept(strip(query))))
        }
        other => other.clone(),
    }
}

/// A premise's encoding: its polarity, then its proposition. `None`
/// for a premise the formal notation cannot express.
///
/// A premise that holds a map or a list of terms has no wire
/// form to encode. It has a reference (see
/// [`reference`](crate::rule::reference)), which is a function of the
/// premise and of nothing else, and that orders it and tells it apart
/// here. Its polarity is tagged apart from an encoded premise's, so the
/// two never read as one another.
fn encode_premise(premise: &Premise) -> Option<Vec<u8>> {
    let (tag, proposition) = match premise {
        Premise::Assert(proposition) => (0u8, proposition),
        Premise::Unless(negation) => (1u8, &negation.0),
    };
    if pattern::holds_shape(proposition) {
        let mut bytes = vec![tag + 2];
        bytes.extend(reference::proposition(proposition)?.as_bytes());
        return Some(bytes);
    }
    let mut bytes = vec![tag];
    bytes.extend(serde_ipld_dagcbor::to_vec(proposition).ok()?);
    Some(bytes)
}

fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>, TypeError> {
    serde_ipld_dagcbor::to_vec(value).map_err(|error| TypeError::TypeInference {
        reason: format!("encoding a rule for its identity: {error}"),
    })
}

/// The labeled variables among `parameters`, by key, in key order.
fn slots<'a>(
    parameters: impl Iterator<Item = (&'a String, &'a Term<Any>)>,
    locals: &[String],
) -> Vec<(String, String)> {
    let mut slots: Vec<(String, String)> = parameters
        .filter_map(|(key, term)| {
            let name = term.name()?;
            locals
                .iter()
                .any(|local| local == name)
                .then(|| (key.clone(), name.to_string()))
        })
        .collect();
    slots.sort();
    slots
}

fn hash(parts: &[&[u8]]) -> Vec<u8> {
    let mut hasher = blake3::Hasher::new();
    for part in parts {
        hasher.update(&(part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    hasher.finalize().as_bytes().to_vec()
}

fn hash_all(parts: &[Vec<u8>]) -> Vec<u8> {
    let parts: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
    hash(&parts)
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use serde_json::{Value, json};

    use crate::error::TypeError;

    use crate::concept::query::ConceptRules;
    use crate::rule::deductive::DeductiveRule;
    use crate::rule::deductive::descriptor::DeductiveRuleDescriptor;

    /// A concept of one entity-valued field.
    fn head(field: &str, attribute: &str) -> Value {
        json!({ "with": { field: { "the": attribute, "as": "entity:" } } })
    }

    /// `of knows is`, each a variable name.
    fn knows(of: &str, is: &str) -> Value {
        json!({
            "assert": head("knows", "social/knows"),
            "where": {
                "this": { "?": { "name": of } },
                "knows": { "?": { "name": is } }
            }
        })
    }

    fn rule_headed(field: &str, when: Vec<Value>) -> DeductiveRule {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": head(field, "social/friend"),
            "when": when,
        }))
        .expect("descriptor parses");
        descriptor.compile().expect("rule compiles")
    }

    fn rule(when: Vec<Value>) -> DeductiveRule {
        rule_headed("friend", when)
    }

    /// `of knows _`, the value a blank.
    fn knows_someone(of: &str) -> Value {
        json!({
            "assert": head("knows", "social/knows"),
            "where": {
                "this": { "?": { "name": of } },
                "knows": { "?": {} }
            }
        })
    }

    /// A body variable used once matches what a blank matches, and binds
    /// nothing anything else reads: naming it does not make another rule,
    /// and the body stored for one decodes to the other's identity.
    #[dialog_common::test]
    fn it_identifies_a_once_used_variable_with_a_blank() {
        let named = rule(vec![knows("this", "friend"), knows("this", "z")]);
        let blank = rule(vec![knows("this", "friend"), knows_someone("this")]);
        assert_eq!(named.this(), blank.this());
        assert_eq!(named.canonical_descriptor(), blank.canonical_descriptor());
        let decoded = DeductiveRule::decode(&named.encode()).expect("the body decodes");
        assert_eq!(decoded.this(), blank.this());
    }

    /// A variable used twice is a join, not a blank: `this` knowing
    /// someone who knows someone is not `this` knowing two people.
    #[dialog_common::test]
    fn it_keeps_a_variable_used_twice_apart_from_blanks() {
        let joined = rule(vec![
            knows("this", "friend"),
            knows("friend", "z"),
            knows("z", "w"),
        ]);
        let apart = rule(vec![
            knows("this", "friend"),
            knows_someone("friend"),
            json!({
                "assert": head("knows", "social/knows"),
                "where": { "this": { "?": {} }, "knows": { "?": { "name": "w" } } }
            }),
        ]);
        assert_ne!(joined.this(), apart.this());
    }

    /// Under `unless` only a blank is a once-used variable: a named
    /// variable the absence test alone uses has nothing to bind it, so
    /// the rule is refused, and the blank spelling is the one rule
    /// there is. A once-used variable beside an absence test is a blank
    /// as anywhere else.
    #[dialog_common::test]
    fn it_identifies_a_once_used_variable_with_a_blank_beside_unless() {
        let absent = |is: Value| {
            json!({
                "assert": head("knows", "social/knows"),
                "where": { "this": { "?": { "name": "friend" } }, "knows": is }
            })
        };
        let compile = |when: Vec<Value>, unless: Value| {
            serde_json::from_value::<DeductiveRuleDescriptor>(json!({
                "deduce": head("friend", "social/friend"),
                "when": when,
                "unless": [unless],
            }))
            .expect("descriptor parses")
            .compile()
        };
        let named_inside = compile(
            vec![knows("this", "friend")],
            absent(json!({ "?": { "name": "z" } })),
        );
        assert!(
            matches!(&named_inside, Err(TypeError::RequiredBindings { .. })),
            "{:?}",
            named_inside.map(|rule| rule.this())
        );
        let blank_inside = compile(vec![knows("this", "friend")], absent(json!({ "?": {} })));
        assert!(blank_inside.is_ok(), "{blank_inside:?}");

        let named = compile(
            vec![knows("this", "friend"), knows("this", "z")],
            absent(json!({ "?": {} })),
        )
        .expect("rule compiles");
        let blank = compile(
            vec![knows("this", "friend"), knows_someone("this")],
            absent(json!({ "?": {} })),
        )
        .expect("rule compiles");
        assert_eq!(named.this(), blank.this());
    }

    /// A head field no premise binds is used once, in the head, and is
    /// no blank: the rule is refused when it compiles, as it was.
    #[dialog_common::test]
    fn it_refuses_a_head_field_the_body_does_not_bind() {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": head("friend", "social/friend"),
            "when": [knows("this", "x"), knows("x", "y"), knows("y", "x")],
        }))
        .expect("descriptor parses");
        let compiled = descriptor.compile();
        assert!(
            matches!(
                &compiled,
                Err(TypeError::UnboundVariable { variable, .. }) if variable == "friend"
            ),
            "{:?}",
            compiled.map(|rule| rule.this())
        );
    }

    /// A head field named `this`, the entity's own name, is refused
    /// with a typed error where it panicked looking up its canonical
    /// name, which only the entity does not get.
    #[dialog_common::test]
    fn it_refuses_a_head_field_named_this() {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": head("this", "social/friend"),
            "when": [knows("this", "x")],
        }))
        .expect("descriptor parses");
        let compiled = descriptor.compile();
        assert!(
            matches!(
                &compiled,
                Err(TypeError::ReservedField { field }) if field == "this"
            ),
            "{compiled:?}"
        );
    }

    /// Calling a local `x` or `a` does not make another rule.
    #[dialog_common::test]
    fn it_identifies_a_rule_by_its_body_not_its_variable_names() {
        let x = rule(vec![knows("this", "x"), knows("x", "friend")]);
        let a = rule(vec![knows("this", "a"), knows("a", "friend")]);
        assert_eq!(x.this(), a.this());
        assert_eq!(x.canonical_descriptor(), a.canonical_descriptor());
    }

    /// Nor does calling the head's field `friend` or `buddy`: the
    /// field name only ties a body variable to the attribute.
    #[dialog_common::test]
    fn it_identifies_a_rule_regardless_of_its_head_field_names() {
        let friend = rule_headed("friend", vec![knows("this", "x"), knows("x", "friend")]);
        let buddy = rule_headed("buddy", vec![knows("this", "x"), knows("x", "buddy")]);
        assert_eq!(friend.this(), buddy.this());
        assert_eq!(
            friend.conclusion().with().keys().collect::<Vec<_>>(),
            vec!["friend"],
            "the working spelling keeps the given field name"
        );
        assert_eq!(
            buddy.conclusion().with().keys().collect::<Vec<_>>(),
            vec!["buddy"]
        );
    }

    /// Listing the premises in another order does not either.
    #[dialog_common::test]
    fn it_identifies_a_rule_regardless_of_premise_order() {
        let forward = rule(vec![knows("this", "x"), knows("x", "friend")]);
        let backward = rule(vec![knows("x", "friend"), knows("this", "x")]);
        assert_eq!(forward.this(), backward.this());
    }

    /// Two bodies with the same premises connected differently are two
    /// rules: a branch at the first hop is not a branch at the second.
    #[dialog_common::test]
    fn it_tells_apart_bodies_that_connect_their_locals_differently() {
        let early = rule(vec![
            knows("this", "x"),
            knows("x", "y"),
            knows("y", "friend"),
            knows("x", "z"),
        ]);
        let late = rule(vec![
            knows("this", "x"),
            knows("x", "y"),
            knows("y", "friend"),
            knows("y", "z"),
        ]);
        assert_ne!(early.this(), late.this());
    }

    /// Locals refinement cannot tell apart (two parallel paths) are
    /// still named the same way whichever is written first.
    #[dialog_common::test]
    fn it_breaks_symmetric_ties_the_same_way_for_every_spelling() {
        let xy = rule(vec![
            knows("this", "x"),
            knows("this", "y"),
            knows("x", "friend"),
            knows("y", "friend"),
        ]);
        let ba = rule(vec![
            knows("b", "friend"),
            knows("this", "b"),
            knows("a", "friend"),
            knows("this", "a"),
        ]);
        assert_eq!(xy.this(), ba.this());
    }

    /// A two-field head deriving `social/<x>` and `social/<y>` from
    /// `source/<x>` and `source/<y>`, its fields named `x` and `y`.
    fn two_fields(x: &str, y: &str, relations: [&str; 2]) -> DeductiveRule {
        let field = |the: &str| json!({ "the": format!("social/{the}"), "as": "text:", "cardinality": "many" });
        let read = |the: &str, name: &str| {
            json!({
                "assert": { "with": { "read": { "the": format!("source/{the}"), "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } }, "read": { "?": { "name": name } } }
            })
        };
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": { x: field(relations[0]), y: field(relations[1]) } },
            "when": [read("first", x), read("second", y)],
        }))
        .expect("descriptor parses");
        descriptor.compile().expect("rule compiles")
    }

    /// The labels a writer generates for head fields (`~0`, `~1`) are
    /// names like any other: numbering them the other way, or naming
    /// them, is one rule.
    #[dialog_common::test]
    fn it_identifies_a_rule_regardless_of_how_its_head_fields_are_numbered() {
        let relations = ["first", "second"];
        let forward = two_fields("~0", "~1", relations);
        let backward = two_fields("~1", "~0", relations);
        let named = two_fields("alpha", "beta", relations);
        assert_eq!(forward.this(), backward.this());
        assert_eq!(forward.this(), named.this());
    }

    /// Two head fields writing one relation are told apart by what they
    /// read, not by their labels, so numbering them the other way is
    /// still one rule.
    #[dialog_common::test]
    fn it_identifies_two_head_fields_on_one_relation_regardless_of_their_labels() {
        let relations = ["seen", "seen"];
        let forward = two_fields("~0", "~1", relations);
        let backward = two_fields("~1", "~0", relations);
        assert_eq!(forward.this(), backward.this());
    }

    /// Which variable reaches the head is structure, not naming:
    /// deriving the first hop is not deriving the second.
    #[dialog_common::test]
    fn it_keeps_the_head_binding_out_of_the_renaming() {
        let direct = rule(vec![knows("this", "friend"), knows("friend", "x")]);
        let indirect = rule(vec![knows("this", "x"), knows("x", "friend")]);
        assert_ne!(direct.this(), indirect.this());
    }

    /// The author's spelling is what the rule shows; the canonical one
    /// is what it hashes and stores. Decoding the stored bytes gives
    /// back the same identity, which is what the content-address check
    /// on hydration relies on, and two spellings of one rule store one
    /// body.
    #[dialog_common::test]
    fn it_stores_the_authored_spelling_under_the_canonical_identity() {
        let authored = rule(vec![knows("x", "friend"), knows("this", "x")]);
        let descriptor = authored.descriptor();
        let names: Vec<String> = descriptor
            .when
            .iter()
            .flat_map(|premise| {
                premise
                    .parameters()
                    .iter()
                    .filter_map(|(_, term)| term.name().map(String::from))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert!(
            names.contains(&"x".to_string()),
            "authored name kept: {names:?}"
        );
        assert_eq!(
            serde_json::to_value(&descriptor.when[0]).unwrap()["where"]["knows"]["?"]["name"],
            "friend",
            "authored order kept"
        );
        let canonical = authored.canonical_descriptor();
        assert_ne!(canonical.deduce.when, descriptor.when);
        // Every variable of the head is labelled; the one entity of a
        // concept's head is named `this`.
        assert!(
            canonical.deduce.assert.iter().all(|write| {
                write.of.name() == Some("this")
                    && write
                        .variables()
                        .into_iter()
                        .all(|name| name == "this" || name.starts_with('~'))
            }),
            "the canonical head is renamed: {:?}",
            canonical.deduce.assert
        );
        let decoded = DeductiveRule::decode(&authored.encode()).expect("stored bytes decode");
        assert_eq!(decoded.this(), authored.this());
        assert_eq!(decoded.canonical_descriptor(), canonical);

        let respelled = rule(vec![knows("this", "y"), knows("y", "friend")]);
        assert_eq!(respelled.encode(), authored.encode(), "one body");
    }

    /// The canonical spelling is a fixed point: a rule compiled from it
    /// is the same rule, with the same canonical spelling. A stored
    /// body holds only that spelling, so this is what lets it load.
    #[dialog_common::test]
    fn it_compiles_its_canonical_spelling_to_the_same_rule() {
        let authored = rule(vec![knows("x", "friend"), knows("this", "x")]);
        let canonical = authored.canonical_descriptor();
        let recompiled = canonical.clone().compile().expect("canonical compiles");
        assert_eq!(recompiled.this(), authored.this());
        assert_eq!(recompiled.canonical_descriptor(), canonical);
    }

    /// A rule installed into a bundle whose concept spells the same
    /// attributes under other field names is respelled onto them, so
    /// the caller's bindings reach its head.
    #[dialog_common::test]
    fn it_respells_an_installed_rule_onto_the_bundles_field_names() {
        let buddy = rule_headed("buddy", vec![knows("this", "x"), knows("x", "buddy")]);
        let friend = rule_headed("friend", vec![knows("this", "x"), knows("x", "friend")]);
        let mut bundle = ConceptRules::new(friend.conclusion());
        bundle.install(buddy.clone());
        let installed = &bundle.installed()[0];
        assert_eq!(
            installed.conclusion().with().keys().collect::<Vec<_>>(),
            vec!["friend"]
        );
        assert_eq!(installed.this(), buddy.this(), "the same rule");
        assert!(
            installed
                .analysis()
                .premises()
                .flat_map(|premise| premise
                    .parameters()
                    .iter()
                    .map(|(_, term)| term.clone())
                    .collect::<Vec<_>>())
                .any(|term| term.name() == Some("friend")),
            "the body binds the head under the bundle's name"
        );
    }

    /// A premise whose concept has a field named `a.0` beside a field `a`
    /// holding a list: the leaf's address and the list's first item's
    /// address are spelled alike, `a.0`.
    fn listed_beside_dotted(first: &str, second: &str, dotted: &str) -> DeductiveRule {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": { "out": { "the": "test/out", "as": "text:" } } },
            "when": [
                {
                    "assert": { "with": {
                        "a": { "the": "test/a", "as": "composite:list" },
                        "a.0": { "the": "test/a0", "as": "text:" }
                    } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "a": { "match": { "list": [
                            { "?": { "name": first } },
                            { "?": { "name": second } }
                        ] } },
                        "a.0": { "?": { "name": dotted } }
                    }
                },
                {
                    "assert": { "with": { "n": { "the": "test/n", "as": "text:" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "n": { "?": { "name": second } }
                    }
                }
            ],
        }))
        .expect("descriptor parses");
        descriptor.compile().expect("rule compiles")
    }

    /// A rule whose premise names a field `a.0` beside a list under `a`:
    /// the concept's fields are re-keyed `#0`, `#1` before the labelling
    /// reads them, so no rule's atom holds two slots under one key, and
    /// the three spellings are three rules, each always named alike. The
    /// entities are pinned as a rule's head became a set of writes; on
    /// `a48d84a2` they were `rule:AxMUyqNy7fP1e6ARBRM7wTiTkBnFhH3t3xKxqDHHorQQ`,
    /// `rule:EG8SVTdtQ1xjapfb45t6vRuPW3tF5z2nhmoP9nX2eYkM` and
    /// `rule:99NvGFqiwGvaHN5ks3kikZAmnnhVBQ5MhnqmkxQGiGzJ`.
    #[dialog_common::test]
    fn it_keeps_the_entity_of_a_rule_with_a_dotted_field_beside_a_list() {
        let cases = [
            (
                listed_beside_dotted("out", "y", "y"),
                "rule:9b5D3LYBstkiLjdP2igFGwMyJLEL5z8Zi2c4irGFZ54e",
            ),
            (
                listed_beside_dotted("y", "out", "y"),
                "rule:9GpUXLtp6TNdcbKfECw2FuuXGCJ9fP9PYbW8VxXcanmV",
            ),
            (
                listed_beside_dotted("out", "y", "out"),
                "rule:9JVqvMWKhaQeqrtHmYGwSMrGtrCMbWwwZNoy6x5k5yM3",
            ),
        ];
        let computed: Vec<String> = cases
            .iter()
            .map(|(rule, _)| rule.this().to_string())
            .collect();
        let pinned: Vec<String> = cases.iter().map(|(_, entity)| entity.to_string()).collect();
        assert_eq!(computed, pinned);
    }
}
