//! A rule's identity: the merkle reference of its canonical spelling.
//!
//! A rule is referenced as a map under [`RULE`] from its parts:
//!
//! - its head, under `deduce` (or `assert!` / `retract!` for an inductive
//!   rule): the head concept by its reference, and each head field bound to
//!   the canonical variable it names;
//! - `when`: the set of its positive premises;
//! - `unless`: the set of its negated premises, when there are any;
//! - `reduce`: each reduced head field to its aggregation, when there are any.
//!
//! A concept premise is the concept by its reference and its `where`
//! bindings, each keyed by the field it binds (the field's attribute and
//! options), not by a field name, since field names are notation. Every other
//! premise is referenced by its wire form, read as a merkle structure: maps,
//! lists, text, numbers and booleans as dialog's own types, and a constant,
//! which the wire form writes as `{"<type entity>": payload}`, as the value it
//! is ([`Value::reference`](crate::Value::reference)).
//!
//! Concepts enter by reference, so a rule is the same whether its concepts
//! are embedded or linked, and nothing a concept's identity leaves out, its
//! description or its attributes' descriptions, can change a rule's.
//!
//! The layer a field reads or writes (`in:`) is not part of an attribute's
//! identity, nor of a concept's, since one attribute's rows may lie on any
//! layer. It is part of a rule's: a rule reading a command in `control:`
//! and one reading it in `memory:` fire on different facts, and a head
//! writing into another layer derives other facts. So a field that names a
//! layer is keyed with it, under `in` beside its other options: a constant
//! layer as the entity it is, and a variable layer (`in: ?at`) as the term
//! the premise binds it to, a variable labelled like any other, or, where
//! the premise binds none, by the slot's place among the premise's layer
//! slots, so the fields that share an unbound slot, and so read in one
//! layer, share a key. A head field's variable layer is the head's
//! variable, labelled with the body's. A field that names no layer is keyed as
//! it always was, so a rule naming none keeps its identity. The concept a
//! field conforms to is read too, so the layers it names are beside its
//! reference, under `conforms`. An attribute premise writes its layer in its wire form, under `in`, and so always
//! had it in its reference.

use crate::rule::canonical::Label;
use std::collections::{BTreeMap, BTreeSet};
use std::{error, fmt};

use dialog_corpus::identity::{BOOLEAN, ENTITY, NUMBER, RECORD, SYMBOL, TEXT};
use merkle_reference::{Reference, Type};
use serde::Serialize;
use serde::ser::{self, SerializeMap as _};

use crate::attribute::The;
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::ConceptQuery;
use crate::constraint::Constraint;
use crate::corpus::Type as ValueType;
use crate::identity::{NULL, RULE, field, type_name};
use crate::negation::Negation;
use crate::parameters::Parameters;
use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped::{Selected, Shaped};
use crate::reduce::ReduceSpec;
use crate::rule::write::{Write, Writes};
use crate::term::Term;
use crate::types::Any;

/// The reference of a rule concluding `conclusion` under `head` (`deduce`,
/// `assert!` or `retract!`) from `premises` and `reduce`, or `None` if a part
/// has no wire form.
pub(crate) fn rule(
    head: &str,
    conclusion: &ConceptDescriptor,
    premises: &[Premise],
    reduce: &[(String, ReduceSpec)],
) -> Option<Reference> {
    let mut when = Vec::new();
    let mut unless = Vec::new();
    for premise in premises {
        match premise {
            Premise::Assert(proposition) => when.push(proposition),
            Premise::Unless(Negation(proposition)) => unless.push(proposition),
        }
    }
    described(
        head,
        conclusion,
        when,
        unless,
        reduce.iter().map(|(name, spec)| (name.as_str(), spec)),
    )
}

/// The reference of a rule from its parts as a descriptor holds them: the
/// positive and the negated propositions, and the reduced head fields.
pub(crate) fn described<'a>(
    head: &str,
    conclusion: &ConceptDescriptor,
    when: impl IntoIterator<Item = &'a Proposition>,
    unless: impl IntoIterator<Item = &'a Proposition>,
    reduce: impl IntoIterator<Item = (&'a str, &'a ReduceSpec)>,
) -> Option<Reference> {
    let when = when
        .into_iter()
        .map(proposition_reference)
        .collect::<Option<Vec<_>>>()?;
    let unless = unless
        .into_iter()
        .map(proposition_reference)
        .collect::<Option<Vec<_>>>()?;
    let mut entries = vec![
        (text(head), head_reference(conclusion)?),
        (text("when"), Type::SET.set(when)),
    ];
    if !unless.is_empty() {
        entries.push((text("unless"), Type::SET.set(unless)));
    }
    let mut aggregations = Vec::new();
    for (name, spec) in reduce {
        aggregations.push((text(name), wire_reference(spec)?));
    }
    if !aggregations.is_empty() {
        entries.push((text("reduce"), Type::MAP.map(aggregations)));
    }
    Some(RULE.map(entries))
}

/// The reference of a rule whose head is a set of writes: `kind` is
/// `deduce` or `induce`, and its head maps `assert` (and `retract`, when
/// it retracts) to the set of its writes. A write is referenced as a map
/// of its attribute (with its options and its layer, as a concept field
/// is keyed) to its terms, so the writes' order is no part of it.
pub(crate) fn writes_rule(
    kind: &str,
    writes: &Writes,
    premises: &[Premise],
    needs: &[String],
    label: &Label,
) -> Option<Reference> {
    let mut when = Vec::new();
    let mut unless = Vec::new();
    for premise in premises {
        match premise {
            Premise::Assert(proposition) => when.push(proposition_reference(proposition)?),
            Premise::Unless(Negation(proposition)) => {
                unless.push(proposition_reference(proposition)?)
            }
        }
    }
    let set = |list: &[Write]| -> Option<Reference> {
        Some(
            Type::SET.set(
                list.iter()
                    .map(write_reference)
                    .collect::<Option<Vec<_>>>()?,
            ),
        )
    };
    let mut head = vec![(text("assert"), set(&writes.assert)?)];
    if !writes.retract.is_empty() {
        head.push((text("retract"), set(&writes.retract)?));
    }
    let mut entries = vec![
        (text(kind), Type::MAP.map(head)),
        (text("when"), Type::SET.set(when)),
    ];
    if !unless.is_empty() {
        entries.push((text("unless"), Type::SET.set(unless)));
    }
    // What a rule needs derived is part of what it is: one set aside
    // while nothing derives a relation is not one that never is.
    if !needs.is_empty() {
        entries.push((
            text("needs"),
            Type::SET.set(needs.iter().map(|need| text(need)).collect::<Vec<_>>()),
        ));
    }
    // So is what fires it, where it is written with a trigger: a rule
    // written without one has the reference it had.
    if let Some(trigger) = &label.trigger {
        let fires = match trigger.alone() {
            Some(relation) => text(relation),
            None => Type::SET.set(trigger.relations().map(text).collect::<Vec<_>>()),
        };
        entries.push((text("trigger"), fires));
    }
    Some(RULE.map(entries))
}

/// A write: its attribute keyed as a field is, with the layer it lands
/// in, and its terms.
fn write_reference(write: &Write) -> Option<Reference> {
    let layer = match write.layer() {
        Some(layer) => Some(wire_reference(layer)?),
        None => None,
    };
    let mut terms = vec![
        (text("of"), term_reference(&write.of)?),
        (text("is"), pattern_reference(&write.is)?),
    ];
    if let Some(key) = &write.key {
        terms.push((text("key"), term_reference(key)?));
    }
    // A fold beside the terms, only where there is one, so a write that
    // folds nothing has the reference it had.
    if let Some(fold) = &write.fold {
        let mut folded = vec![(text("apply"), text(&fold.apply.to_string()))];
        if let Some(by) = &fold.by {
            folded.push((text("by"), term_reference(by)?));
        }
        if let Some(fits) = &fold.fits {
            folded.push((text("fits"), pattern_reference(fits)?));
        }
        terms.push((text("fold"), Type::MAP.map(folded)));
    }
    // Keyed as `field_reference` keys a field of the attribute, with no
    // conformance: a write names none.
    let mut options = Vec::new();
    if write.optional {
        options.push((field::OPTIONAL, field::TRUE));
    }
    if let Some(layer) = layer {
        options.push((field::IN, layer));
    }
    let key = Type::LIST.list([write.attribute.reference(), Type::MAP.map(options)]);
    Some(Type::LIST.list([key, Type::MAP.map(terms)]))
}

/// A head: the concept, and each field bound to the variable it names,
/// keyed with the layer the field writes into when it names one.
fn head_reference(conclusion: &ConceptDescriptor) -> Option<Reference> {
    let bindings = conclusion
        .with()
        .iter()
        .map(|(name, field)| {
            let layer = match field.descriptor().layer() {
                Some(layer) => Some(wire_reference(layer)?),
                None => None,
            };
            Some((field_reference(field, layer)?, text(name)))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(Type::MAP.map([
        (text("concept"), conclusion.reference()),
        (text("bind"), Type::MAP.map(bindings)),
    ]))
}

/// A premise's proposition: a concept application by its concept and
/// bindings, anything else by its wire form.
///
/// An equality a side of which is a map or a list of terms has
/// no wire form. It is referenced as its wire form would be read, with
/// each side by its [`pattern_reference`], so an equality between two
/// terms has the reference it always had.
fn proposition_reference(proposition: &Proposition) -> Option<Reference> {
    match proposition {
        Proposition::Concept(query) => concept_premise(query),
        Proposition::Constraint(Constraint::Equality(equality))
            if equality.this.is_composite() || equality.is.is_composite() =>
        {
            Some(Type::MAP.map([
                (text("assert"), text("==")),
                (
                    text("where"),
                    Type::MAP.map([
                        (text("this"), pattern_reference(&equality.this)?),
                        (text("is"), pattern_reference(&equality.is)?),
                    ]),
                ),
            ]))
        }
        Proposition::Shaped(shaped) => shaped_reference(shaped),
        other => wire_reference(other),
    }
}

/// A shaped premise (see [`shaped`](crate::proposition::shaped)): its
/// kind and each of its parameters by its place, a pattern by its
/// [`pattern_reference`], so a pattern's map has one reference however
/// its entries were given and a premise holding a term in every cell is
/// never one.
fn shaped_reference(shaped: &Shaped) -> Option<Reference> {
    let (kind, head) = match shaped {
        Shaped::Read(read) => {
            let the = match &read.the {
                Selected::Relation(the) => wire_reference(the)?,
                Selected::Collection(the) => text(&the.to_string()),
            };
            let mut head = vec![
                (text("the"), the),
                (
                    text("cardinality"),
                    text(match read.cardinality {
                        crate::Cardinality::One => "one",
                        crate::Cardinality::Many => "many",
                    }),
                ),
            ];
            if let Some(pick) = &read.pick {
                head.push((text("pick"), wire_reference(pick)?));
            }
            if read.optional {
                head.push((text("optional"), field::TRUE));
            }
            // The read's parameters are what is renamed, so they leave out
            // a `deduced` that is no variable.
            if let Term::Constant(_) = &read.deduced {
                head.push((text("deduced"), term_reference(&Term::from(&read.deduced))?));
            }
            ("read", Type::MAP.map(head))
        }
        Shaped::Formula(cells) => ("formula", text(cells.formula().name())),
    };
    let parameters = shaped.parameters();
    let mut terms = parameters
        .iter()
        .map(|(name, term)| {
            let reference = match parameters.shape(name) {
                Some(pattern) => pattern_reference(pattern)?,
                None => term_reference(term)?,
            };
            Some((text(name), reference))
        })
        .collect::<Option<Vec<_>>>()?;
    // A read lists `deduced` among its parameters only where it is a
    // variable. Written out, `true` or `false`, it says which facts are
    // read, so it is part of the rule as it is of a read of no pattern.
    if let Shaped::Read(read) = shaped
        && read.deduced.is_constant()
    {
        terms.push((
            text("deduced"),
            term_reference(&Term::<Any>::from(&read.deduced))?,
        ));
    }
    Some(Type::MAP.map([
        (text("shaped"), text(kind)),
        (text("assert"), head),
        (text("where"), Type::MAP.map(terms)),
    ]))
}

/// The reference of a premise's proposition, for whatever orders
/// premises by it.
pub(crate) fn proposition(proposition: &Proposition) -> Option<Reference> {
    proposition_reference(proposition)
}

/// The reference of a pattern, for whatever orders bindings by it.
pub(crate) fn pattern(pattern: &Pattern) -> Option<Reference> {
    pattern_reference(pattern)
}

/// A pattern, by its parts: a leaf as the term it is, and a map
/// or a list of terms as a map from its shape to its parts' references,
/// with what takes the entries or items it did not name beside them.
/// The same pattern has the same reference however its map's entries
/// were given, and no layout of a value of the shape is part of it.
pub(crate) fn pattern_reference(pattern: &Pattern) -> Option<Reference> {
    let parts = |patterns: &[Pattern]| -> Option<Reference> {
        Some(
            Type::LIST.list(
                patterns
                    .iter()
                    .map(pattern_reference)
                    .collect::<Option<Vec<_>>>()?,
            ),
        )
    };
    Some(match pattern {
        Pattern::Term(term) => term_reference(term)?,
        Pattern::Map(map) => {
            let entries = map
                .entries()
                .iter()
                .map(|(key, part)| Some((key.reference(), pattern_reference(part)?)))
                .collect::<Option<Vec<_>>>()?;
            let mut shape = vec![(text("map:"), Type::MAP.map(entries))];
            if let Some(rest) = map.rest() {
                shape.push((text("rest"), term_reference(rest)?));
            }
            Type::MAP.map(shape)
        }
        Pattern::List(list) => {
            let kind = match list.is_tuple() {
                true => "list:",
                false => "composite-list:",
            };
            let mut shape = vec![(text(kind), parts(list.items())?)];
            // A run that is a pattern is named by the pattern, in
            // place of the blank that stands for what it takes.
            match list.each() {
                Some(each) => shape.push((text("each"), pattern_reference(each)?)),
                None => {
                    if let Some(run) = list.run() {
                        shape.push((text("run"), term_reference(run)?));
                    }
                }
            }
            // The last items, written only where there are some, so
            // that a pattern with none is named as it was before.
            if !list.after().is_empty() {
                shape.push((text("after"), parts(list.after())?));
            }
            Type::MAP.map(shape)
        }
        // The parts in the pattern's own order, which neither the order
        // they were written in nor a variable's name has a say in: the
        // parts written alone, then the runs where there are some.
        Pattern::Set(set) => {
            let named = |patterns: Vec<&Pattern>| -> Option<Reference> {
                Some(
                    Type::LIST.list(
                        patterns
                            .into_iter()
                            .map(pattern_reference)
                            .collect::<Option<Vec<_>>>()?,
                    ),
                )
            };
            // The set of what its parts are is named apart from the
            // pattern that parts a set by the same parts.
            let ones = match set.is_built() {
                true => "members:",
                false => "set:",
            };
            let mut shape = vec![(text(ones), named(set.ones().collect())?)];
            let runs: Vec<&Pattern> = set.runs().collect();
            if !runs.is_empty() {
                shape.push((text("runs"), named(runs)?));
            }
            Type::MAP.map(shape)
        }
    })
}

/// What a concept application binds under `name`: a term, or the map
/// or list of terms it holds there.
fn binding_reference(query: &ConceptQuery, name: &str) -> Option<Option<Reference>> {
    match query.terms.shape(name) {
        Some(pattern) => Some(Some(pattern_reference(pattern)?)),
        None => match query.terms.get(name) {
            Some(term) => Some(Some(term_reference(term)?)),
            None => Some(None),
        },
    }
}

/// A concept application: the concept by reference, and its bindings keyed
/// by the field each binds. A collection field binds its key and its value,
/// under `the` and `is`; a binding that names no field (the entity, `this`)
/// is keyed by its name.
///
/// A field that names a layer is keyed with it (see [`layer_reference`]),
/// and is listed even where the premise binds nothing to it, bound to a
/// blank, so the layer it reads in is never left out. The slot a variable
/// layer is bound under is then part of the field's key, not a binding of
/// its own.
fn concept_premise(query: &ConceptQuery) -> Option<Reference> {
    let collections: BTreeSet<&str> = query
        .predicate
        .collections()
        .map(|(name, _)| name)
        .collect();
    let mut named: BTreeSet<String> = BTreeSet::new();
    named.extend(
        query
            .predicate
            .with()
            .iter()
            .filter_map(|(_, field)| field.descriptor().layer().and_then(Term::name))
            .map(String::from),
    );
    let slots = unbound_slots(query, &collections)?;
    let mut bindings = Vec::new();
    for (name, field) in query.predicate.with().iter() {
        named.insert(name.to_string());
        if collections.contains(name) {
            named.insert(The::key_operand(name));
        }
        let layer = layer_reference(query, field, &slots)?;
        let binding = match field_binding(query, name, &collections)? {
            Some(binding) => binding,
            None if layer.is_some() || field.descriptor().reads_deduced_alone() => blank()?,
            None => continue,
        };
        bindings.push((field_reference(field, layer)?, binding));
    }
    for name in query.terms.keys() {
        if !named.contains(name.as_str())
            && let Some(binding) = binding_reference(query, name)?
        {
            bindings.push((text(name), binding));
        }
    }
    Some(Type::MAP.map([
        (text("assert"), query.predicate.reference()),
        (text("where"), Type::MAP.map(bindings)),
    ]))
}

/// What a concept application binds to the field `name`: a term, or
/// the map or list of terms it holds there, and a collection field its
/// key and its value, under `the` and `is`.
fn field_binding(
    query: &ConceptQuery,
    name: &str,
    collections: &BTreeSet<&str>,
) -> Option<Option<Reference>> {
    if !collections.contains(name) {
        return binding_reference(query, name);
    }
    let mut entry = Vec::new();
    if let Some(the) = binding_reference(query, &The::key_operand(name))? {
        entry.push((text("the"), the));
    }
    if let Some(is) = binding_reference(query, name)? {
        entry.push((text("is"), is));
    }
    Some(Some(Type::MAP.map(entry)))
}

/// What a concept application binds its layer slot `slot` to, `Some(None)`
/// where it binds it to nothing or to a blank: a slot so bound reads in
/// any layer, as one left unbound does.
fn slot_binding(query: &ConceptQuery, slot: &str) -> Option<Option<Reference>> {
    match query.terms.get(slot) {
        Some(term) if term.is_blank() => Some(None),
        _ => binding_reference(query, slot),
    }
}

/// The variable layers (`in: ?at`) the fields of `query` read in that the
/// premise binds to nothing, each once, in an order no name sets: each
/// slot by the fields that read in it, each field by its key without its
/// layer and what the premise binds to it. Slots that tie hold fields
/// alike, so either may come first and the rule reads the same.
fn unbound_slots(query: &ConceptQuery, collections: &BTreeSet<&str>) -> Option<Vec<String>> {
    let mut slots: BTreeMap<&str, Vec<(Reference, Reference)>> = BTreeMap::new();
    for (name, field) in query.predicate.with().iter() {
        let Some(slot) = field.descriptor().layer().and_then(Term::name) else {
            continue;
        };
        if slot_binding(query, slot)?.is_some() || field_parameter(query, slot).is_some() {
            continue;
        }
        let binding = match field_binding(query, name, collections)? {
            Some(binding) => binding,
            None => blank()?,
        };
        slots
            .entry(slot)
            .or_default()
            .push((field_reference(field, None)?, binding));
    }
    let mut slots: Vec<(Vec<(Reference, Reference)>, &str)> = slots
        .into_iter()
        .map(|(slot, mut fields)| {
            fields.sort_by(|a, b| {
                (a.0.as_bytes(), a.1.as_bytes()).cmp(&(b.0.as_bytes(), b.1.as_bytes()))
            });
            (fields, slot)
        })
        .collect();
    let read = |fields: &[(Reference, Reference)]| {
        fields
            .iter()
            .map(|(field, binding)| (*field.as_bytes(), *binding.as_bytes()))
            .collect::<Vec<_>>()
    };
    slots.sort_by_cached_key(|(fields, _)| read(fields));
    Some(
        slots
            .into_iter()
            .map(|(_, slot)| slot.to_string())
            .collect(),
    )
}

/// The layer `field` reads in, as a premise over it names it: a constant
/// layer as the entity it is, a variable layer as the variable the
/// premise binds its slot to, or, where the premise binds it to none (no
/// term, or a blank), as the slot's place among `slots`, the premise's
/// unbound layer slots. A slot the premise leaves unbound still joins the
/// fields that read in it, so which fields share one is part of the rule,
/// and what it is called is not. `Some(None)` when the field names no
/// layer; `None` when the layer has no wire form.
fn layer_reference(
    query: &ConceptQuery,
    field: &ConceptFieldDescriptor,
    slots: &[String],
) -> Option<Option<Reference>> {
    let Some(layer) = field.descriptor().layer() else {
        return Some(None);
    };
    let Some(slot) = layer.name() else {
        return Some(Some(wire_reference(layer)?));
    };
    // A slot named like a field is the field's parameter, bound or not:
    // it is said by the field it names, never by its own name.
    let reference = match field_parameter(query, slot) {
        Some((target, keyed)) => {
            let mut parts = vec![field::IN, text("field"), field_reference(target, None)?];
            if keyed {
                parts.push(text("key"));
            }
            Type::LIST.list(parts)
        }
        None => match slot_binding(query, slot)? {
            Some(bound) => bound,
            None => {
                let place = slots.iter().position(|known| known == slot)?;
                Type::LIST.list([field::IN, text(&place.to_string())])
            }
        },
    };
    Some(Some(reference))
}

/// The field whose parameter `name` is in `query`, and whether it is the
/// field's key: the parameters an application binds, its fields, a
/// collection field's key and its layer slots, share one name space, so a
/// layer slot named like a field is that field's.
fn field_parameter<'q>(
    query: &'q ConceptQuery,
    name: &str,
) -> Option<(&'q ConceptFieldDescriptor, bool)> {
    query
        .predicate
        .with()
        .iter()
        .find_map(|(field, descriptor)| {
            if field == name {
                Some((descriptor, false))
            } else if matches!(descriptor.the(), The::Collection { .. })
                && The::is_key_operand(name, field)
            {
                Some((descriptor, true))
            } else {
                None
            }
        })
}

/// A concept field, as a binding's key: its attribute's reference and its
/// options, which together say what the field reads, with the layer it
/// reads or writes in under `in` when it names one. `None` when a layer it
/// names has no wire form.
fn field_reference(field: &ConceptFieldDescriptor, layer: Option<Reference>) -> Option<Reference> {
    let mut options = Vec::new();
    if field.is_optional() {
        options.push((field::OPTIONAL, field::TRUE));
    }
    if let Some(target) = field.conforms() {
        options.push((field::CONFORMS, conformed_reference(target)?));
    }
    if let Some(layer) = layer {
        options.push((field::IN, layer));
    }
    // Of a rule the engine rewrote, which is never stored: its plans are kept
    // by its identity, apart from those of one that reads what is stored too.
    if field.descriptor().reads_deduced_alone() {
        options.push((text("deduced"), field::TRUE));
    }
    Some(Type::LIST.list([field.descriptor().reference(), Type::MAP.map(options)]))
}

/// The concept a field's value conforms to: its reference, and, where it
/// or a concept it conforms to names a layer, beside it the set of its
/// fields that do, each with the layer. A concept's own reference holds no
/// layer, and which one it is read in is part of the rule that reads it.
///
/// It is read by its entity alone, so it is a premise that binds nothing,
/// and a variable layer it names is a slot left unbound, one named like a
/// field of it among them: the rule is spelled so before it is read here
/// (`unjoined` in [`canonical`](crate::rule::canonical)).
///
/// Two bodies can share a reference where a concept reads one attribute
/// twice and one of the reads names no layer: the fields are a set, and the
/// concept's own reference counts no repeat. They read the same facts.
fn conformed_reference(target: &ConceptDescriptor) -> Option<Reference> {
    if !names_layer(target) {
        return Some(target.reference());
    }
    let query = ConceptQuery {
        terms: Parameters::new(),
        predicate: target.clone(),
    };
    let collections = target.collections().map(|(name, _)| name).collect();
    let slots = unbound_slots(&query, &collections)?;
    let mut layered = Vec::new();
    for (_, field) in target.with().iter() {
        let layer = layer_reference(&query, field, &slots)?;
        if layer.is_some() || field.conforms().is_some_and(names_layer) {
            layered.push(field_reference(field, layer)?);
        }
    }
    Some(Type::LIST.list([target.reference(), Type::SET.set(layered)]))
}

/// Whether a field of `concept`, or of a concept one conforms to, names
/// the layer it is read in.
fn names_layer(concept: &ConceptDescriptor) -> bool {
    concept.with().iter().any(|(_, field)| {
        field.descriptor().layer().is_some() || field.conforms().is_some_and(names_layer)
    })
}

/// A blank term, as a binding of a field a premise does not bind.
fn blank() -> Option<Reference> {
    wire_reference(&Term::<Any>::blank())
}

fn term_reference(term: &Term<Any>) -> Option<Reference> {
    // An untyped variable's wire form is `{"?": {"name": name}}`: its
    // reference is built as the wire form's would be, without the tree.
    if let Term::Variable {
        name: Some(name), ..
    } = term
        && term.kind().is_none()
    {
        return Some(Type::MAP.map([(text("?"), Type::MAP.map([(text("name"), text(name))]))]));
    }
    wire_reference(term)
}

fn text(value: &str) -> Reference {
    TEXT.reference_of(value.as_bytes())
}

/// The reference of `value`'s wire form, read as a merkle structure, or
/// `None` if it has no wire form.
pub(crate) fn wire_reference<T: Serialize + ?Sized>(value: &T) -> Option<Reference> {
    value.serialize(Wire).ok().map(|node| node.reference())
}

/// A wire form, as a tree.
enum Node {
    Unit,
    Bool(bool),
    /// A number's `dialog-number` encoding.
    Number(Vec<u8>),
    Text(String),
    Bytes(Vec<u8>),
    List(Vec<Node>),
    Map(Vec<(Node, Node)>),
}

impl Node {
    fn reference(&self) -> Reference {
        match self {
            Node::Map(entries) => {
                if let [(Node::Text(tag), payload)] = entries.as_slice()
                    && let Some(constant) = constant(tag, payload)
                {
                    return constant;
                }
                Type::MAP.map(
                    entries
                        .iter()
                        .map(|(key, value)| (keyed(key, value), value.reference())),
                )
            }
            Node::List(items) => Type::LIST.list(items.iter().map(Node::reference)),
            Node::Text(value) => text(value),
            Node::Bool(value) => BOOLEAN.reference_of(&[u8::from(*value)]),
            Node::Number(content) => NUMBER.reference_of(content),
            Node::Bytes(bytes) => Reference::hash(bytes),
            Node::Unit => NULL.reference_of(&[]),
        }
    }
}

/// The reference of a map's `key`, over `value`. A tuple and a list, as a
/// member of a type and as the tag of a constant, go by the names they are
/// identified by (see [`type_name`]) and not by the wire's words.
/// Nothing else a wire form holds writes `tuple` or `list` over an empty map.
fn keyed(key: &Node, value: &Node) -> Reference {
    let Node::Text(word) = key else {
        return key.reference();
    };
    let member = matches!(value, Node::Map(entries) if entries.is_empty());
    match word.as_str() {
        "tuple" if member => text("list"),
        "list" if member => text("composite-list"),
        "composite:tuple" => text(&type_name(ValueType::Tuple)),
        "composite:list" => text(&type_name(ValueType::List)),
        word => text(word),
    }
}

/// A constant in its wire form, `{"<type entity>": payload}`, referenced as
/// the value it is, so it agrees with
/// [`Value::reference`](crate::Value::reference).
fn constant(tag: &str, payload: &Node) -> Option<Reference> {
    Some(match (tag, payload) {
        ("text:", Node::Text(value)) => TEXT.reference_of(value.as_bytes()),
        ("entity:", Node::Text(value)) => ENTITY.reference_of(value.as_bytes()),
        ("symbol:", Node::Text(value)) => SYMBOL.reference_of(value.as_bytes()),
        ("boolean:", Node::Bool(value)) => BOOLEAN.reference_of(&[u8::from(*value)]),
        ("decimal:", Node::Text(text)) => {
            NUMBER.reference_of(&text.parse::<dialog_number::Number>().ok()?.to_bytes())
        }
        ("natural:" | "integer:" | "float:", Node::Number(content)) => NUMBER.reference_of(content),
        ("bytes:", payload) => Reference::hash(&bytes_of(payload)?),
        ("record:", payload) => RECORD.reference_of(&bytes_of(payload)?),
        _ => return None,
    })
}

/// A byte string, written either as bytes or, as `Vec<u8>` serializes, as a
/// sequence of numbers from 0 to 255.
fn bytes_of(node: &Node) -> Option<Vec<u8>> {
    match node {
        Node::Bytes(bytes) => Some(bytes.clone()),
        Node::List(items) => items
            .iter()
            .map(|item| match item {
                Node::Number(content) => dialog_number::decode_i128(content)
                    .ok()
                    .flatten()
                    .and_then(|value| u8::try_from(value).ok()),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

/// Why a value has no wire form.
#[derive(Debug)]
struct Unwritable(String);

impl fmt::Display for Unwritable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl error::Error for Unwritable {}

impl ser::Error for Unwritable {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Unwritable(message.to_string())
    }
}

/// A serializer that builds a value's wire form as a [`Node`] tree. It is a
/// binary format, so a [`Value`](crate::Value) writes itself tagged by its
/// type.
struct Wire;

fn number_of(encode: impl FnOnce(&mut Vec<u8>)) -> Node {
    let mut content = Vec::with_capacity(12);
    encode(&mut content);
    Node::Number(content)
}

impl ser::Serializer for Wire {
    type Ok = Node;
    type Error = Unwritable;
    type SerializeSeq = Sequence;
    type SerializeTuple = Sequence;
    type SerializeTupleStruct = Sequence;
    type SerializeTupleVariant = Variant<Sequence>;
    type SerializeMap = Entries;
    type SerializeStruct = Entries;
    type SerializeStructVariant = Variant<Entries>;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn serialize_bool(self, value: bool) -> Result<Node, Unwritable> {
        Ok(Node::Bool(value))
    }
    fn serialize_i8(self, value: i8) -> Result<Node, Unwritable> {
        self.serialize_i128(i128::from(value))
    }
    fn serialize_i16(self, value: i16) -> Result<Node, Unwritable> {
        self.serialize_i128(i128::from(value))
    }
    fn serialize_i32(self, value: i32) -> Result<Node, Unwritable> {
        self.serialize_i128(i128::from(value))
    }
    fn serialize_i64(self, value: i64) -> Result<Node, Unwritable> {
        self.serialize_i128(i128::from(value))
    }
    fn serialize_i128(self, value: i128) -> Result<Node, Unwritable> {
        Ok(number_of(|out| dialog_number::encode_i128(value, out)))
    }
    fn serialize_u8(self, value: u8) -> Result<Node, Unwritable> {
        self.serialize_u128(u128::from(value))
    }
    fn serialize_u16(self, value: u16) -> Result<Node, Unwritable> {
        self.serialize_u128(u128::from(value))
    }
    fn serialize_u32(self, value: u32) -> Result<Node, Unwritable> {
        self.serialize_u128(u128::from(value))
    }
    fn serialize_u64(self, value: u64) -> Result<Node, Unwritable> {
        self.serialize_u128(u128::from(value))
    }
    fn serialize_u128(self, value: u128) -> Result<Node, Unwritable> {
        Ok(number_of(|out| dialog_number::encode_u128(value, out)))
    }
    fn serialize_f32(self, value: f32) -> Result<Node, Unwritable> {
        self.serialize_f64(f64::from(value))
    }
    fn serialize_f64(self, value: f64) -> Result<Node, Unwritable> {
        Ok(number_of(|out| dialog_number::encode_f64(value, out)))
    }
    fn serialize_char(self, value: char) -> Result<Node, Unwritable> {
        Ok(Node::Text(value.to_string()))
    }
    fn serialize_str(self, value: &str) -> Result<Node, Unwritable> {
        Ok(Node::Text(value.to_string()))
    }
    fn serialize_bytes(self, value: &[u8]) -> Result<Node, Unwritable> {
        Ok(Node::Bytes(value.to_vec()))
    }
    fn serialize_none(self) -> Result<Node, Unwritable> {
        Ok(Node::Unit)
    }
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Node, Unwritable> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<Node, Unwritable> {
        Ok(Node::Unit)
    }
    fn serialize_unit_struct(self, _name: &'static str) -> Result<Node, Unwritable> {
        Ok(Node::Unit)
    }
    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<Node, Unwritable> {
        Ok(Node::Text(variant.to_string()))
    }
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<Node, Unwritable> {
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Node, Unwritable> {
        Ok(Node::Map(vec![(
            Node::Text(variant.to_string()),
            value.serialize(Wire)?,
        )]))
    }
    fn serialize_seq(self, length: Option<usize>) -> Result<Sequence, Unwritable> {
        Ok(Sequence(Vec::with_capacity(length.unwrap_or(0))))
    }
    fn serialize_tuple(self, length: usize) -> Result<Sequence, Unwritable> {
        Ok(Sequence(Vec::with_capacity(length)))
    }
    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        length: usize,
    ) -> Result<Sequence, Unwritable> {
        Ok(Sequence(Vec::with_capacity(length)))
    }
    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        length: usize,
    ) -> Result<Variant<Sequence>, Unwritable> {
        Ok(Variant(variant, Sequence(Vec::with_capacity(length))))
    }
    fn serialize_map(self, length: Option<usize>) -> Result<Entries, Unwritable> {
        Ok(Entries::with_capacity(length.unwrap_or(0)))
    }
    fn serialize_struct(self, _name: &'static str, length: usize) -> Result<Entries, Unwritable> {
        Ok(Entries::with_capacity(length))
    }
    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        length: usize,
    ) -> Result<Variant<Entries>, Unwritable> {
        Ok(Variant(variant, Entries::with_capacity(length)))
    }
}

/// A sequence being written.
struct Sequence(Vec<Node>);

impl ser::SerializeSeq for Sequence {
    type Ok = Node;
    type Error = Unwritable;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Unwritable> {
        self.0.push(value.serialize(Wire)?);
        Ok(())
    }
    fn end(self) -> Result<Node, Unwritable> {
        Ok(Node::List(self.0))
    }
}

impl ser::SerializeTuple for Sequence {
    type Ok = Node;
    type Error = Unwritable;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Unwritable> {
        ser::SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<Node, Unwritable> {
        ser::SerializeSeq::end(self)
    }
}

impl ser::SerializeTupleStruct for Sequence {
    type Ok = Node;
    type Error = Unwritable;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Unwritable> {
        ser::SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<Node, Unwritable> {
        ser::SerializeSeq::end(self)
    }
}

/// A map or struct being written.
struct Entries {
    entries: Vec<(Node, Node)>,
    key: Option<Node>,
}

impl Entries {
    fn with_capacity(capacity: usize) -> Self {
        Entries {
            entries: Vec::with_capacity(capacity),
            key: None,
        }
    }
}

impl ser::SerializeMap for Entries {
    type Ok = Node;
    type Error = Unwritable;
    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Unwritable> {
        self.key = Some(key.serialize(Wire)?);
        Ok(())
    }
    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Unwritable> {
        let key = self
            .key
            .take()
            .ok_or_else(|| Unwritable("a map value without a key".into()))?;
        self.entries.push((key, value.serialize(Wire)?));
        Ok(())
    }
    fn end(self) -> Result<Node, Unwritable> {
        Ok(Node::Map(self.entries))
    }
}

impl ser::SerializeStruct for Entries {
    type Ok = Node;
    type Error = Unwritable;
    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Unwritable> {
        self.serialize_entry(key, value)
    }
    fn end(self) -> Result<Node, Unwritable> {
        ser::SerializeMap::end(self)
    }
}

/// An enum variant with fields, written `{variant: fields}`.
struct Variant<T>(&'static str, T);

impl ser::SerializeTupleVariant for Variant<Sequence> {
    type Ok = Node;
    type Error = Unwritable;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Unwritable> {
        ser::SerializeSeq::serialize_element(&mut self.1, value)
    }
    fn end(self) -> Result<Node, Unwritable> {
        Ok(Node::Map(vec![(
            Node::Text(self.0.to_string()),
            ser::SerializeSeq::end(self.1)?,
        )]))
    }
}

impl ser::SerializeStructVariant for Variant<Entries> {
    type Ok = Node;
    type Error = Unwritable;
    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Unwritable> {
        self.1.serialize_entry(key, value)
    }
    fn end(self) -> Result<Node, Unwritable> {
        Ok(Node::Map(vec![(
            Node::Text(self.0.to_string()),
            ser::SerializeMap::end(self.1)?,
        )]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Value;
    use crate::attribute::Relation;
    use crate::corpus::Entity;
    use crate::error::TypeError;
    use crate::rule::body::format_of;
    use crate::rule::{
        DeduceDescriptor, DeductiveRule, DeductiveRuleDescriptor, InductiveRule,
        InductiveRuleDescriptor,
    };

    /// A constant inside a premise's wire form references as the value it
    /// is, so a constant has one identity wherever it appears.
    #[dialog_common::test]
    fn it_references_a_wire_constant_as_its_value() {
        let entity: Entity = "foo:".parse().unwrap();
        let symbol: Relation = "person/name".parse().unwrap();
        for value in [
            Value::String("foo:".into()),
            Value::Entity(entity),
            Value::Symbol(symbol.into()),
            Value::Boolean(true),
            Value::UnsignedInt(5),
            Value::SignedInt(-5),
            Value::Float(5.5),
            Value::Bytes(vec![1, 2, 3]),
            Value::Record(vec![4, 5]),
        ] {
            assert_eq!(wire_reference(&value), Some(value.reference()), "{value:?}");
        }
        // A natural, an integer and a float of one number are one constant.
        assert_eq!(
            wire_reference(&Value::UnsignedInt(5)),
            wire_reference(&Value::Float(5.0))
        );
    }

    fn compile(json: serde_json::Value) -> DeductiveRule {
        let descriptor: DeductiveRuleDescriptor =
            serde_json::from_value(json).expect("descriptor parses");
        descriptor.compile().expect("rule compiles")
    }

    fn employee(person_description: &str, constant: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "deduce": { "with": {
                "name": { "the": "org/employee-name", "as": "text:" }
            } },
            "when": [{
                "assert": { "with": {
                    "name": { "the": "org/person-name", "as": "text:", "description": person_description },
                    "level": { "the": "org/person-level" }
                } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "name": { "?": { "name": "name" } },
                    "level": constant
                }
            }]
        })
    }

    /// An attribute's description is not part of any identity, so it
    /// cannot change a rule's: the rule's concepts enter by reference.
    #[dialog_common::test]
    fn it_leaves_descriptions_out_of_a_rules_identity() {
        let a = compile(employee(
            "A person's name",
            serde_json::json!({ "integer:": 5 }),
        ));
        let b = compile(employee(
            "What they are called",
            serde_json::json!({ "integer:": 5 }),
        ));
        assert_eq!(a.this(), b.this());
    }

    /// A rule's constants are identified by value: a natural, an integer
    /// and a float of one number make one rule, and another number makes
    /// another.
    #[dialog_common::test]
    fn it_identifies_a_rules_constants_by_value() {
        let integer = compile(employee("", serde_json::json!({ "integer:": 5 })));
        let natural = compile(employee("", serde_json::json!({ "natural:": 5 })));
        let float = compile(employee("", serde_json::json!({ "float:": 5.0 })));
        let other = compile(employee("", serde_json::json!({ "integer:": 6 })));
        assert_eq!(integer.this(), natural.this());
        assert_eq!(integer.this(), float.this());
        assert_ne!(integer.this(), other.this());
    }

    /// A premise's field names are notation: a premise reading the same
    /// attributes under other names, binding the same terms, is the same
    /// premise, and the rule the same rule.
    #[dialog_common::test]
    fn it_keys_a_premises_bindings_by_what_they_read() {
        let renamed = serde_json::json!({
            "deduce": { "with": {
                "name": { "the": "org/employee-name", "as": "text:" }
            } },
            "when": [{
                "assert": { "with": {
                    "called": { "the": "org/person-name", "as": "text:" },
                    "rank": { "the": "org/person-level" }
                } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "called": { "?": { "name": "name" } },
                    "rank": { "integer:": 5 }
                }
            }]
        });
        assert_eq!(
            compile(renamed).this(),
            compile(employee("", serde_json::json!({ "integer:": 5 }))).this()
        );
    }

    /// What the head derives is part of the identity: the same body
    /// concluding another attribute is another rule.
    #[dialog_common::test]
    fn it_tells_rules_apart_by_their_head() {
        let mut other = employee("", serde_json::json!({ "integer:": 5 }));
        other["deduce"]["with"]["name"]["the"] = serde_json::json!("org/manager-name");
        assert_ne!(
            compile(other).this(),
            compile(employee("", serde_json::json!({ "integer:": 5 }))).this()
        );
    }

    /// With several variables, the canonical labeling orders them by the
    /// shapes of the premises they occur in; a description must not
    /// reorder them.
    #[dialog_common::test]
    fn it_leaves_descriptions_out_of_the_labeling() {
        let rule = |first: &str, second: &str| {
            compile(serde_json::json!({
                "deduce": { "with": {
                    "manager": { "the": "org/manager-of", "as": "entity:" }
                } },
                "when": [
                    {
                        "assert": { "with": {
                            "team": { "the": "org/member-of", "as": "entity:", "description": first }
                        } },
                        "where": {
                            "this": { "?": { "name": "this" } },
                            "team": { "?": { "name": "team" } }
                        }
                    },
                    {
                        "assert": { "with": {
                            "lead": { "the": "org/team-lead", "as": "entity:", "description": second }
                        } },
                        "where": {
                            "this": { "?": { "name": "team" } },
                            "lead": { "?": { "name": "manager" } }
                        }
                    }
                ]
            }))
        };
        let plain = rule("", "");
        for (first, second) in [
            ("a", "b"),
            ("zzz", "aaa"),
            ("", "something long"),
            ("x", ""),
        ] {
            assert_eq!(
                rule(first, second).this(),
                plain.this(),
                "{first:?} {second:?}"
            );
        }
    }
    /// Three rules that hold no pattern: their entities and the blake3 of
    /// their bodies, pinned, so a change to what a rule hashes or stores
    /// is a change this test names. Each is written as a set of writes.
    #[dialog_common::test]
    fn it_keeps_the_name_and_the_bytes_of_a_rule_that_holds_no_pattern() {
        let inductive: InductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "assert!": { "with": {
                "tag": { "the": "org/tag", "as": "text:", "cardinality": "many" }
            } },
            "when": [{
                "assert": { "with": {
                    "label": { "the": "org/label", "as": "text:" }
                } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "label": { "?": { "name": "tag" } }
                }
            }]
        }))
        .expect("descriptor parses");
        let inductive = inductive.compile().expect("rule compiles");
        let rules = [
            (
                compile(employee("", serde_json::json!({ "integer:": 5 }))).this(),
                compile(employee("", serde_json::json!({ "integer:": 5 }))).encode(),
            ),
            (
                compile(employee("", serde_json::json!({ "text:": "senior" }))).this(),
                compile(employee("", serde_json::json!({ "text:": "senior" }))).encode(),
            ),
            (inductive.this(), inductive.encode()),
        ];
        let named: Vec<(String, String)> = rules
            .iter()
            .map(|(entity, body)| (entity.to_string(), blake3::hash(body).to_hex().to_string()))
            .collect();
        assert_eq!(
            named,
            PINNED.map(|(a, b)| (a.to_string(), b.to_string())).to_vec()
        );
        for (_, body) in &rules {
            assert_eq!(format_of(body), Some(6));
        }
    }

    /// The toggle a command flips: an inductive rule that reads the
    /// command in `layer` (any layer with none), reads the item's `done`
    /// and asserts it negated.
    fn toggle(layer: Option<&str>) -> InductiveRule {
        let mut command = serde_json::json!({ "the": "demo.grocery.toggle/item", "as": "entity:" });
        if let Some(layer) = layer {
            command["in"] = layer.into();
        }
        let rule: InductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "flipped": { "the": "demo.grocery/done", "as": "boolean:" } } },
            "when": [
                {
                    "assert": { "with": { "item": command } },
                    "where": { "this": { "?": {} }, "item": { "?": { "name": "this" } } }
                },
                {
                    "assert": { "with": { "done": { "the": "demo.grocery/done", "as": "boolean:" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "done": { "?": { "name": "done" } }
                    }
                },
                {
                    "assert": "boolean/not",
                    "where": {
                        "value": { "?": { "name": "done" } },
                        "is": { "?": { "name": "flipped" } }
                    }
                }
            ]
        }))
        .expect("descriptor parses");
        rule.compile().expect("rule compiles")
    }

    /// The layer a concept premise reads in is part of the rule: the
    /// command read in `control:`, in `memory:` and in any layer are
    /// three rules, each under its own entity.
    #[dialog_common::test]
    fn it_tells_rules_apart_by_the_layer_a_premise_reads() {
        let control = toggle(Some("control:")).this();
        let memory = toggle(Some("memory:")).this();
        let any = toggle(None).this();
        assert_ne!(control, memory);
        assert_ne!(control, any);
        assert_ne!(memory, any);
    }

    /// Two rules that differ in nothing, their layer included, are one
    /// rule, however their variables and fields are named and their
    /// premises ordered.
    #[dialog_common::test]
    fn it_identifies_one_rule_reading_one_layer() {
        assert_eq!(
            toggle(Some("control:")).this(),
            toggle(Some("control:")).this()
        );
        let renamed: InductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "value": { "the": "demo.grocery/done", "as": "boolean:" } } },
            "when": [
                {
                    "assert": "boolean/not",
                    "where": {
                        "value": { "?": { "name": "was" } },
                        "is": { "?": { "name": "value" } }
                    }
                },
                {
                    "assert": { "with": { "status": { "the": "demo.grocery/done", "as": "boolean:" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "status": { "?": { "name": "was" } }
                    }
                },
                {
                    "assert": { "with": { "target": {
                        "the": "demo.grocery.toggle/item", "as": "entity:", "in": "control:"
                    } } },
                    "where": { "this": { "?": {} }, "target": { "?": { "name": "this" } } }
                }
            ]
        }))
        .expect("descriptor parses");
        assert_eq!(
            renamed.compile().expect("rule compiles").this(),
            toggle(Some("control:")).this()
        );
    }

    /// A rule that names no layer is identified as it was before the
    /// layer was part of a rule's identity: naming no layer adds nothing
    /// to its reference. At 9459be00, where all three spellings of the
    /// toggle shared one entity, it was
    /// `rule:4ZJR3ppeERC74yJuvChp6qahS15qxgpeDrj3ymZdJMBx`; the toggle
    /// types its `boolean/not` variables, and a type is now written by
    /// its names rather than the lattice's bits, and its head is now a set
    /// of writes (`rule:2YKQm1KqbAs9EwGoNHtyr1UQ9c5Ga9S6E1WCHR3uV1PR` with
    /// its types named, before that), so this pins the entity it has now.
    #[dialog_common::test]
    fn it_keeps_the_identity_of_a_rule_that_names_no_layer() {
        assert_eq!(
            toggle(None).this().to_string(),
            "rule:BVfbHob6udwR3jSSjAEQr2qXG8NitdXrgfFBmTzqbbo"
        );
    }

    /// The layer a head writes into is part of the rule: the same body
    /// concluding into `memory:` derives other facts than one concluding
    /// into the primary layer or into `control:`.
    #[dialog_common::test]
    fn it_tells_rules_apart_by_the_layer_their_head_writes() {
        let mut layered = employee("", serde_json::json!({ "integer:": 5 }));
        layered["deduce"]["with"]["name"]["in"] = serde_json::json!("memory:");
        let mut other = layered.clone();
        other["deduce"]["with"]["name"]["in"] = serde_json::json!("control:");
        let plain = compile(employee("", serde_json::json!({ "integer:": 5 }))).this();
        let layered = compile(layered).this();
        assert_ne!(layered, plain);
        assert_ne!(layered, compile(other).this());
    }

    /// A field's layer counts where the premise binds nothing to the
    /// field: a negated read of a flag in `control:` is not one in any
    /// layer, nor one in `memory:`.
    #[dialog_common::test]
    fn it_keeps_the_layer_of_a_field_the_premise_does_not_bind() {
        let unless = |layer: Option<&str>| {
            let mut flag = serde_json::json!({ "the": "org/flag", "as": "text:" });
            if let Some(layer) = layer {
                flag["in"] = layer.into();
            }
            let mut rule = employee("", serde_json::json!({ "integer:": 5 }));
            rule["unless"] = serde_json::json!([{
                "assert": { "with": { "flag": flag } },
                "where": { "this": { "?": { "name": "this" } } }
            }]);
            compile(rule).this()
        };
        assert_ne!(unless(Some("control:")), unless(None));
        assert_ne!(unless(Some("control:")), unless(Some("memory:")));
    }

    /// A rule whose one premise reads two fields in variable layers, the
    /// slots `first` and `second` bound to the head's variables `bound`.
    fn variable_layers(first: &str, second: &str, bound: [&str; 2]) -> DeductiveRule {
        compile(serde_json::json!({
            "deduce": { "with": {
                "seen": { "the": "log/seen", "as": "entity:" },
                "heard": { "the": "log/heard", "as": "entity:" }
            } },
            "when": [{
                "assert": { "with": {
                    "ping": { "the": "cmd/ping", "as": "entity:", "in": { "?": { "name": first } } },
                    "pong": { "the": "cmd/pong", "as": "entity:", "in": { "?": { "name": second } } }
                } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    first: { "?": { "name": bound[0] } },
                    second: { "?": { "name": bound[1] } }
                }
            }]
        }))
    }

    /// A variable layer is keyed by the variable the premise binds it to,
    /// labelled like any other: which field reads in which layer is part
    /// of the rule.
    #[dialog_common::test]
    fn it_keys_a_variable_layer_by_the_variable_it_binds() {
        let rule = variable_layers("a", "b", ["seen", "heard"]);
        assert_eq!(
            rule.this(),
            variable_layers("a", "b", ["seen", "heard"]).this()
        );
        assert_ne!(
            rule.this(),
            variable_layers("a", "b", ["heard", "seen"]).this(),
            "each field read in the layer of the other"
        );
        assert_ne!(
            rule.this(),
            variable_layers("b", "a", ["heard", "seen"]).this(),
            "the slots swapped between the fields, each still bound as named"
        );
        assert_eq!(
            rule.this(),
            variable_layers("b", "a", ["seen", "heard"]).this(),
            "the slots renamed: each field still reads in the layer of the \
             variable its slot is bound to"
        );
        assert_eq!(
            rule.encode(),
            variable_layers("b", "a", ["seen", "heard"]).encode(),
            "the slots renamed, one body"
        );
        for (first, second) in [("x", "y"), ("c", "d")] {
            let named = variable_layers(first, second, ["seen", "heard"]);
            let swapped = variable_layers(second, first, ["seen", "heard"]);
            assert_eq!(named.this(), rule.this(), "{first}, {second}: renamed");
            assert_eq!(named.this(), swapped.this(), "{first}, {second}: swapped");
            assert_eq!(
                named.encode(),
                swapped.encode(),
                "{first}, {second}: one body"
            );
        }
    }

    /// A rule whose one premise reads `ping` in the layer slot `first`
    /// and `pong` in the slot `second`, neither slot bound by the
    /// premise.
    fn unbound_layers(first: &str, second: &str) -> DeductiveRule {
        compile(serde_json::json!({
            "deduce": { "with": {
                "seen": { "the": "log/seen", "as": "entity:" },
                "heard": { "the": "log/heard", "as": "entity:" }
            } },
            "when": [{
                "assert": { "with": {
                    "ping": { "the": "cmd/ping", "as": "entity:", "in": { "?": { "name": first } } },
                    "pong": { "the": "cmd/pong", "as": "entity:", "in": { "?": { "name": second } } }
                } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "ping": { "?": { "name": "seen" } },
                    "pong": { "?": { "name": "heard" } }
                }
            }]
        }))
    }

    /// A layer slot the premise leaves unbound still joins the fields
    /// that name it: `ping` and `pong` read in one layer when they share
    /// a slot, in any two when they do not. So the two are two rules,
    /// and what the shared slot is called is not part of either.
    #[dialog_common::test]
    fn it_tells_rules_apart_by_which_fields_share_an_unbound_layer() {
        let shared = unbound_layers("a", "a");
        assert_ne!(
            shared.this(),
            unbound_layers("a", "b").this(),
            "one layer for both fields, or one each"
        );
        assert_eq!(
            shared.this(),
            unbound_layers("z", "z").this(),
            "the shared slot renamed"
        );
        assert_eq!(
            unbound_layers("a", "b").this(),
            unbound_layers("b", "a").this(),
            "two slots of their own, renamed"
        );
    }

    /// What a premise's layer slot is called is not part of the rule's
    /// stored body either, bound or not: every spelling of a rule stores
    /// one body, so two of them installed are one rule, not two bodies
    /// under its entity.
    #[dialog_common::test]
    fn it_stores_one_body_for_a_layer_slot_however_it_is_called() {
        assert_eq!(
            unbound_layers("a", "a").encode(),
            unbound_layers("z", "z").encode(),
            "one body for the shared slot however it is called"
        );
        assert_eq!(
            variable_layers("a", "b", ["seen", "heard"]).encode(),
            variable_layers("c", "d", ["seen", "heard"]).encode(),
            "one body for bound slots however they are called"
        );
    }

    /// A rule whose one premise reads `ping` in the layer slot `a` and
    /// `pong` in the slot `b`, the slots bound to the variables `layers`,
    /// which nothing else reads.
    fn layers_bound_once(layers: [&str; 2]) -> DeductiveRule {
        compile(serde_json::json!({
            "deduce": { "with": {
                "seen": { "the": "log/seen", "as": "entity:" },
                "heard": { "the": "log/heard", "as": "entity:" }
            } },
            "when": [{
                "assert": { "with": {
                    "ping": { "the": "cmd/ping", "as": "entity:", "in": { "?": { "name": "a" } } },
                    "pong": { "the": "cmd/pong", "as": "entity:", "in": { "?": { "name": "b" } } }
                } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "ping": { "?": { "name": "seen" } },
                    "pong": { "?": { "name": "heard" } },
                    "a": { "?": { "name": layers[0] } },
                    "b": { "?": { "name": layers[1] } }
                }
            }]
        }))
    }

    /// The rule a compiled rule runs, its working premises, is the rule
    /// it is stored as. Two slots bound to one variable nothing else
    /// reads read `ping` and `pong` in one layer, whichever it is; the
    /// identity and the body say so, and so must the premises the rule
    /// evaluates, or the rule as compiled pairs a `ping` and a `pong`
    /// from two layers that the rule read back from its body does not.
    #[dialog_common::test]
    fn it_runs_slots_sharing_a_variable_read_once_in_one_layer_as_stored() {
        let shared = layers_bound_once(["layer", "layer"]);
        let apart = layers_bound_once(["one", "other"]);
        assert_ne!(shared.this(), apart.this(), "one layer, or one each");
        let running = |rule: &DeductiveRule| {
            DeductiveRule::new(
                rule.conclusion().clone(),
                rule.analysis().premises().cloned().collect(),
            )
            .expect("the premises a rule runs compile")
        };
        let decoded = DeductiveRule::decode(&shared.encode()).expect("the body decodes");
        assert_eq!(decoded.this(), shared.this(), "the body is the rule");
        assert_eq!(
            running(&shared).this(),
            shared.this(),
            "the premises the rule runs read both fields in one layer"
        );
        assert_eq!(
            running(&shared).encode(),
            running(&decoded).encode(),
            "the rule as compiled runs what the rule as stored runs"
        );
        assert_eq!(running(&apart).this(), apart.this(), "one layer each");
    }

    /// A head whose `out` field writes into the layer `?at`, with `at`
    /// bound by the premise reading `source`.
    fn head_layer(source: &str) -> serde_json::Value {
        serde_json::json!({
            "deduce": { "with": {
                "out": { "the": "probe/out", "as": "text:", "in": { "?": { "name": "at" } } }
            } },
            "when": [{
                "assert": { "with": {
                    "out": { "the": "probe.source/out", "as": "text:" },
                    "at": { "the": source, "as": "entity:" }
                } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "out": { "?": { "name": "out" } },
                    "at": { "?": { "name": "at" } }
                }
            }]
        })
    }

    /// Two heads writing into `?at`, `at` bound by different attributes,
    /// are two rules.
    #[dialog_common::test]
    fn it_tells_apart_heads_writing_into_layers_bound_by_different_attributes() {
        let first: Result<DeductiveRuleDescriptor, _> =
            serde_json::from_value(head_layer("probe.source/first"));
        let second: Result<DeductiveRuleDescriptor, _> =
            serde_json::from_value(head_layer("probe.source/second"));
        let (first, second) = (
            first.expect("descriptor parses").compile(),
            second.expect("descriptor parses").compile(),
        );
        match (first, second) {
            (Ok(first), Ok(second)) => assert_ne!(first.this(), second.this()),
            (first, second) => panic!("a head layer variable: {first:?} {second:?}"),
        }
        let swapped = |layer: &str, other: &str| {
            compile(serde_json::json!({
                "deduce": { "with": {
                    "out": { "the": "probe/out", "as": "text:", "in": { "?": { "name": "at" } } }
                } },
                "when": [{
                    "assert": { "with": {
                        "out": { "the": "probe.source/out", "as": "text:" },
                        "first": { "the": "probe.source/first", "as": "entity:" },
                        "second": { "the": "probe.source/second", "as": "entity:" }
                    } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "out": { "?": { "name": "out" } },
                        "first": { "?": { "name": layer } },
                        "second": { "?": { "name": other } }
                    }
                }]
            }))
        };
        let rule = swapped("at", "elsewhere");
        let decoded = DeductiveRule::decode(&rule.encode()).expect("its body decodes");
        assert_eq!(decoded.this(), rule.this(), "the body round-trips");
        assert_ne!(
            rule.this(),
            swapped("elsewhere", "at").this(),
            "the layer written is the first's, or the second's"
        );
    }

    /// A head writing into a layer its body binds nowhere names no layer
    /// to write into: it is refused as it compiles, as a variable a
    /// premise needs bound and nothing binds is, not written into the
    /// primary layer. Nor is one bound only under `unless`, which binds
    /// nothing.
    #[dialog_common::test]
    fn it_refuses_a_head_writing_into_a_layer_its_body_binds_nowhere() {
        let mut nowhere = head_layer("probe.source/at");
        nowhere["deduce"]["with"]["out"]["in"] = serde_json::json!({ "?": { "name": "nowhere" } });
        let mut negated = nowhere.clone();
        negated["unless"] = serde_json::json!([{
            "assert": { "with": { "at": { "the": "probe.source/else", "as": "entity:" } } },
            "where": { "this": { "?": { "name": "this" } }, "at": { "?": { "name": "nowhere" } } }
        }]);
        for rule in [nowhere, negated] {
            let descriptor: DeductiveRuleDescriptor =
                serde_json::from_value(rule).expect("descriptor parses");
            let compiled = descriptor.compile();
            assert!(
                matches!(
                    &compiled,
                    Err(TypeError::RequiredBindings { required }) if required.contains("nowhere")
                ),
                "{:?}",
                compiled.map(|rule| rule.this())
            );
        }
    }

    /// A variable's reference, built directly, is the reference of its
    /// wire form; a typed variable, a blank and a constant take the wire.
    #[dialog_common::test]
    fn it_references_a_variable_as_its_wire_form() {
        use crate::Term;
        use crate::types::Any;
        for term in [
            Term::<Any>::var("this"),
            Term::<Any>::var("~0"),
            Term::<Any>::var("is/key"),
        ] {
            assert_eq!(term_reference(&term), wire_reference(&term), "{term:?}");
        }
    }

    /// The slot a premise binds a variable layer under is notation, as a
    /// field name is: one rule with its slots renamed is one rule, one
    /// body. Before, the canonical spelling kept the slot's name, so
    /// `("x", "y")` and `("y", "x")` were two rules.
    #[dialog_common::test]
    fn it_does_not_key_a_variable_layer_by_the_name_of_its_slot() {
        for (first, second) in [("x", "y"), ("a", "b"), ("slot", "at")] {
            let rule = variable_layers(first, second, ["seen", "heard"]);
            let renamed = variable_layers(second, first, ["seen", "heard"]);
            assert_eq!(rule.this(), renamed.this(), "{first} {second}");
            assert_eq!(rule.encode(), renamed.encode(), "{first} {second}");
            let other = variable_layers("p", "q", ["seen", "heard"]);
            assert_eq!(rule.this(), other.this(), "{first} {second}");
        }
    }

    /// An attribute premise writes its layer under `in` in its wire
    /// form, so its layer is part of the rule's identity, as it was.
    #[dialog_common::test]
    fn it_tells_rules_apart_by_the_layer_an_attribute_premise_reads() {
        use crate::attribute::query::AttributeQuery;
        use crate::{Cardinality, ConceptDescriptor, Term, the};
        let head: ConceptDescriptor = serde_json::from_value(serde_json::json!({
            "with": { "out": { "the": "probe/out" } }
        }))
        .expect("a concept");
        let read = |layer: Option<&str>| {
            let query = AttributeQuery::new(
                Term::from(the!("probe.source/out")),
                Term::<Entity>::var("this"),
                Term::var("out"),
                Term::blank(),
                Some(Cardinality::One),
            );
            let query = match layer {
                Some(layer) => {
                    query.with_layer(Term::from(layer.parse::<Entity>().expect("an entity")))
                }
                None => query,
            };
            DeductiveRule::new(head.clone(), vec![query.into()])
                .expect("the rule compiles")
                .this()
        };
        assert_ne!(read(Some("control:")), read(None));
        assert_ne!(read(Some("control:")), read(Some("memory:")));
        assert_eq!(read(Some("control:")), read(Some("control:")));
    }

    /// A read whose value is a pattern lists `deduced` among its
    /// parameters only where it is a variable; written out, it is part
    /// of its rule's identity all the same: left out, `true` and `false`
    /// are three rules, and two alike are one.
    #[dialog_common::test]
    fn it_tells_rules_apart_by_whether_a_pattern_read_asks_for_deduced_facts() {
        use crate::proposition::shaped::{Read, Selected, Shaped};
        use crate::{Cardinality, ConceptDescriptor, Pattern, Term, the};
        let head: ConceptDescriptor = serde_json::from_value(serde_json::json!({
            "with": { "out": { "the": "probe/out" } }
        }))
        .expect("a concept");
        let read = |deduced: Term<bool>| {
            let read = Shaped::read(Read {
                the: Selected::Relation(Term::from(the!("probe.source/out"))),
                cardinality: Cardinality::Many,
                pick: None,
                optional: false,
                of: Term::<Entity>::var("this"),
                is: Pattern::map([("map".to_string(), Term::<Any>::var("out"))])
                    .expect("a map pattern"),
                key: None,
                cause: Term::blank(),
                layer: Term::blank(),
                deduced,
            })
            .expect("a read");
            DeductiveRule::new(head.clone(), vec![Premise::Assert(read)])
                .expect("the rule compiles")
                .this()
        };
        let both = read(Term::blank());
        let deduced = read(Term::from(true));
        let written = read(Term::from(false));
        assert_ne!(deduced, both, "fixing it to true is another rule");
        assert_ne!(written, both, "fixing it to false is another rule");
        assert_ne!(deduced, written, "true and false are two rules");
        assert_eq!(read(Term::from(true)), deduced, "alike, one rule");
        assert_eq!(read(Term::blank()), both, "alike, one rule");
    }

    /// Whether an attribute premise asks for deduced facts is part of
    /// its rule's identity: a rule that fixes `deduced` is another rule
    /// than one that leaves it out, `true` another than `false`, and two
    /// rules alike in everything are one. A variable in its place is
    /// named canonically, as any other variable is, and one nothing
    /// else reads is a blank.
    #[dialog_common::test]
    fn it_tells_rules_apart_by_whether_an_attribute_premise_asks_for_deduced_facts() {
        use crate::attribute::query::AttributeQuery;
        use crate::{Cardinality, ConceptDescriptor, Term, the};
        let head: ConceptDescriptor = serde_json::from_value(serde_json::json!({
            "with": { "out": { "the": "probe/out" } }
        }))
        .expect("a concept");
        let read = |deduced: Term<bool>| {
            let query = AttributeQuery::new(
                Term::from(the!("probe.source/out")),
                Term::<Entity>::var("this"),
                Term::var("out"),
                Term::blank(),
                Some(Cardinality::Many),
            )
            .with_deduced(deduced);
            DeductiveRule::new(head.clone(), vec![query.into()])
                .expect("the rule compiles")
                .this()
        };
        let both = read(Term::blank());
        let deduced = read(Term::from(true));
        let written = read(Term::from(false));
        assert_ne!(deduced, both, "fixing it to true is another rule");
        assert_ne!(written, both, "fixing it to false is another rule");
        assert_ne!(deduced, written, "true and false are two rules");
        assert_eq!(read(Term::from(true)), deduced, "alike, one rule");
        assert_eq!(read(Term::blank()), both, "alike, one rule");
        assert_eq!(
            read(Term::var("made")),
            read(Term::var("how")),
            "a variable is named canonically"
        );
        assert_eq!(
            read(Term::var("made")),
            both,
            "a variable nothing else reads is the blank"
        );
    }

    /// Every operand of a read whose value is a pattern, or that reads by
    /// key, is part of its rule's identity: changing any one of them is
    /// another rule, and the rule is read back as itself. A constant
    /// `deduced` was left out, so two rules answering differently shared
    /// an entity.
    #[dialog_common::test]
    fn it_tells_rules_apart_by_every_operand_of_a_read_of_a_pattern() {
        use crate::{ConceptDescriptor, Premise};
        use serde_json::{Value as Json, json};
        use std::collections::HashMap;
        let head: ConceptDescriptor = serde_json::from_value(json!({
            "with": { "out": { "the": "probe/out" } }
        }))
        .expect("a concept");
        // Binds what the head takes, whatever the read under test binds.
        let bound = || -> Premise {
            let read = serde_json::from_value::<Proposition>(json!({
                "assert": { "the": { "symbol:": "probe/bound" }, "cardinality": "many" },
                "where": {
                    "of": { "?": { "name": "this" } },
                    "is": { "?": { "name": "out" } },
                },
            }));
            Premise::Assert(read.expect("a read"))
        };
        let pattern = |key: &str| json!({ "match": { "map": [[{ "text:": key }, { "?": { "name": "out" } }]] } });
        let relation = json!({
            "assert": { "the": { "symbol:": "probe.source/out" }, "cardinality": "one" },
            "where": { "of": { "?": { "name": "this" } }, "is": pattern("a") },
        });
        let keyed = json!({
            "assert": {
                "the": { "domain": "probe.source", "keyed": "dictionary" },
                "cardinality": "one",
            },
            "where": {
                "of": { "?": { "name": "this" } },
                "is": { "?": { "name": "out" } },
                "key": { "text:": "a" },
            },
        });
        type Change = (&'static str, &'static str, Json);
        let spelled: Vec<(&str, Json, Vec<Change>)> = vec![
            (
                "a pattern",
                relation,
                vec![
                    ("assert", "the", json!({ "symbol:": "probe.source/other" })),
                    ("assert", "cardinality", json!("many")),
                    ("where", "of", json!({ "entity:": "id:one" })),
                    ("where", "is", pattern("b")),
                    ("where", "cause", json!({ "?": { "name": "out" } })),
                    ("where", "in", json!({ "entity:": "memory:" })),
                    ("where", "in", json!({ "?": { "name": "this" } })),
                    ("where", "deduced", json!(true)),
                    ("where", "deduced", json!(false)),
                ],
            ),
            (
                "an entry",
                keyed,
                vec![
                    (
                        "assert",
                        "the",
                        json!({ "domain": "probe.other", "keyed": "dictionary" }),
                    ),
                    ("assert", "cardinality", json!("many")),
                    ("assert", "optional", json!(true)),
                    ("where", "key", json!({ "text:": "b" })),
                    ("where", "key", json!({ "?": {} })),
                    ("where", "in", json!({ "entity:": "memory:" })),
                    ("where", "deduced", json!(true)),
                    ("where", "deduced", json!(false)),
                ],
            ),
        ];
        let mut wrong = Vec::new();
        for (what, plain, changes) in spelled {
            let mut seen: HashMap<String, String> = HashMap::new();
            let changed = changes.into_iter().map(|(part, slot, value)| {
                let mut read = plain.clone();
                read[part][slot] = value.clone();
                (format!("{slot}: {value}"), read)
            });
            for (change, read) in [("as it is".to_string(), plain.clone())]
                .into_iter()
                .chain(changed)
            {
                let premise = match serde_json::from_value::<Proposition>(read) {
                    Ok(read) => Premise::Assert(read),
                    Err(error) => {
                        wrong.push(format!("{what}, {change}: {error}"));
                        continue;
                    }
                };
                let rule = match DeductiveRule::new(head.clone(), vec![bound(), premise]) {
                    Ok(rule) => rule,
                    Err(error) => {
                        wrong.push(format!("{what}, {change}: {error}"));
                        continue;
                    }
                };
                let entity = rule.this().to_string();
                let back = DeductiveRule::decode(&rule.encode()).expect("reads back");
                assert_eq!(back.this(), rule.this(), "{what}, {change}");
                if let Some(other) = seen.insert(entity, change.clone()) {
                    wrong.push(format!("{what}: `{change}` and `{other}` are one rule"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// `probe/out(this) = o`, for the target `o` of `this`, where the target
    /// conforms to `conforms`.
    fn conforming(conforms: serde_json::Value) -> DeductiveRule {
        let var = |name: &str| serde_json::json!({ "?": { "name": name } });
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "o": { "the": "probe/out", "as": "entity:" } } },
            "when": [{
                "assert": { "with": { "target": {
                    "the": "cmd.ping/target", "as": "entity:", "conforms": conforms
                } } },
                "where": { "this": var("this"), "target": var("o") }
            }]
        }))
        .expect("descriptor parses");
        descriptor.compile().expect("rule compiles")
    }

    /// The layer a concept is read in is part of the rule where a field's
    /// value conforms to the concept too, at any depth: five such rules
    /// shared one entity. Which of its fields share a layer the rule leaves
    /// unbound is part of it, and what that layer is called is not.
    #[dialog_common::test]
    fn it_tells_rules_apart_by_the_layer_a_conformed_concept_reads() {
        use serde_json::{Value as Json, json};
        let var = |name: &str| json!({ "?": { "name": name } });
        let concept = |title: Option<Json>, body: Option<Json>| {
            let field = |the: &str, layer: Option<Json>| {
                let mut field = json!({ "the": the, "as": "text:" });
                if let Some(layer) = layer {
                    field["in"] = layer;
                }
                field
            };
            json!({ "with": {
                "title": field("doc/title", title), "body": field("doc/body", body)
            } })
        };
        let nested = |layer: Option<&str>| {
            json!({ "with": { "owner": {
                "the": "doc/owner", "as": "entity:",
                "conforms": concept(layer.map(Json::from), None),
            } } })
        };
        let spelled = [
            ("none", concept(None, None)),
            ("memory", concept(Some("memory:".into()), None)),
            ("session", concept(Some("session:tab".into()), None)),
            ("channel", concept(Some("channel:mail".into()), None)),
            ("memory, body", concept(None, Some("memory:".into()))),
            ("one variable", concept(Some(var("a")), Some(var("a")))),
            ("two variables", concept(Some(var("a")), Some(var("b")))),
            ("nested, none", nested(None)),
            ("nested, memory", nested(Some("memory:"))),
            ("nested, session", nested(Some("session:tab"))),
        ];
        let mut seen: BTreeMap<String, &str> = BTreeMap::new();
        for (what, conforms) in spelled {
            let rule = conforming(conforms);
            let back = DeductiveRule::decode(&rule.encode()).expect("reads back");
            assert_eq!(back.this(), rule.this(), "{what}: reads back as itself");
            let other = seen.insert(rule.this().to_string(), what);
            assert_eq!(other, None, "{what}: one rule with another");
        }
        // The same command read by an inductive rule, its target checked in
        // two layers.
        let induced = |layer: &str| {
            let descriptor: InductiveRuleDescriptor = serde_json::from_value(json!({
                "assert!": { "with": { "seen": { "the": "log/seen", "as": "entity:" } } },
                "when": [{
                    "assert": { "with": { "target": {
                        "the": "cmd.ping/target", "as": "entity:", "in": "channel:",
                        "conforms": concept(Some(layer.into()), None)
                    } } },
                    "where": { "this": var("this"), "target": var("seen") }
                }]
            }))
            .expect("descriptor parses");
            descriptor.compile().expect("rule compiles").this()
        };
        assert_ne!(induced("memory:"), induced("session:tab"));
        assert_eq!(
            conforming(concept(Some(var("a")), Some(var("a")))).this(),
            conforming(concept(Some(var("z")), Some(var("z")))).this(),
            "what an unbound layer is called is no part of the rule"
        );
    }

    /// A layer variable of a conformed concept that is named like a field of
    /// it, or `this`, is a layer of its own, as it is in a premise. It was
    /// read as the field's value and said by the field it names, without
    /// that field's layer, so two rules with two bodies shared an entity and
    /// answered by which was installed first.
    #[dialog_common::test]
    fn it_reads_a_layer_named_like_a_field_of_a_conformed_concept_as_its_own() {
        use serde_json::{Value as Json, json};
        let var = |name: &str| json!({ "?": { "name": name } });
        let field = |the: &str, layer: Json| json!({ "the": the, "as": "entity:", "in": layer });
        let (one, two) = (Json::from("session:one"), Json::from("session:two"));
        let nested = |target: Json| {
            json!({ "with": { "owner": {
                "the": "doc/owner", "as": "entity:", "conforms": target
            } } })
        };
        let fixed = |layer: &str| {
            json!({ "with": {
                "a": field("x/a", one.clone()), "b": field("x/a", two.clone()),
                "c": field("x/b", var(layer)),
            } })
        };
        let four = |last: &str| {
            json!({ "with": {
                "a": field("x/a", var("s")), "b": field("x/a", var("t")),
                "c": field("x/b", var("a")), "d": field("x/c", var(last)),
            } })
        };
        let pair = |a: &str, b: &str| json!({ "with": { "a": field("x/a", var(a)), "b": field("x/a", var(b)) } });
        // Each is one rule, with one body, whatever its layers are called.
        for spelled in [
            vec![fixed("a"), fixed("b"), fixed("this"), fixed("s")],
            vec![pair("a", "b"), pair("b", "a"), pair("s", "t")],
            vec![four("b"), four("s2"), four("d")],
            vec![nested(fixed("a")), nested(fixed("b")), nested(fixed("s"))],
        ] {
            let rules: Vec<_> = spelled.into_iter().map(conforming).collect();
            for rule in &rules {
                assert_eq!(rule.this(), rules[0].this());
                assert_eq!(rule.encode(), rules[0].encode());
                let back = DeductiveRule::decode(&rule.encode()).expect("reads back");
                assert_eq!(back.this(), rule.this());
            }
        }
        // Which fields share a layer is part of the rule still.
        assert_ne!(
            conforming(pair("a", "a")).this(),
            conforming(pair("a", "b")).this()
        );
        assert_ne!(conforming(four("a")).this(), conforming(four("b")).this());
    }

    /// What a conformed concept calls its fields is no part of a rule, nor
    /// of how its variables are numbered.
    #[dialog_common::test]
    fn it_identifies_one_rule_however_a_conformed_concept_names_its_fields() {
        use serde_json::json;
        let var = |name: &str| json!({ "?": { "name": name } });
        let rule = |names: [&str; 2]| {
            let read = |the: &str, name: &str, of: &str, is: &str| {
                json!({
                    "assert": { "with": { "target": {
                        "the": the, "as": "entity:",
                        "conforms": { "with": { name: { "the": "doc/title", "as": "text:" } } }
                    } } },
                    "where": { "this": var(of), "target": var(is) }
                })
            };
            let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
                "deduce": { "with": { "o": { "the": "probe/out", "as": "entity:" } } },
                "when": [
                    read("cmd/a", names[0], "this", "x"),
                    read("cmd/b", names[1], "x", "y"),
                    read("cmd/c", names[0], "y", "z"),
                    read("cmd/d", names[1], "z", "o"),
                ]
            }))
            .expect("descriptor parses");
            descriptor.compile().expect("rule compiles")
        };
        let first = rule(["title", "title"]);
        for names in [
            ["name", "name"],
            ["a", "b"],
            ["zz", "q"],
            ["label", "title"],
        ] {
            assert_eq!(rule(names).this(), first.this(), "{names:?}");
        }
    }

    /// Captured when a rule's head became a set of writes. At e0c35af,
    /// in format 4, they were `rule:7PA3y6a4vvM4D3R2Q2ki2cZjxzQ4WakbyAQAxBDy8tdL`,
    /// `rule:fGodzcuj6H3zSw1WNU8WdKe6Adthu7UsJXYheZPix4b` and
    /// `rule:4saY3Sudyy5pLcqCBJ1DAgp7pYJeB5QrkMGVeGQW3JsC`.
    const PINNED: [(&str, &str); 3] = [
        (
            "rule:2dK3MnXUamtyEgco8PMqsPVBkqX9rEGdQqgGpvkPzzna",
            "e90f9e04bb93c7d66fd48372b35a1aab9bef5260a9e61dcf4cabac3f85aee22a",
        ),
        (
            "rule:G6vvp1aoA2dRbUz4iaPVFDhq1zd4xqAb5dukPgzNcGXx",
            "e14c4fabcebe1fd41b06b542d34171c3ba24c567af83f80cd1111396b75f8a11",
        ),
        (
            "rule:772QzGGYYB4dDXkkxGRGqaD22A6FXUgwLLMvw82g34Ct",
            "78fa77eefb7bda5eebcfb87cfbff76a5edd9913b749d99cab915519e41fdb6d4",
        ),
    ];

    /// Rules that name no variable layer: none at all, a constant one on
    /// a premise, on the head or on both, and one on a negated premise.
    /// Each by its entity and the blake3 of its body.
    fn constant_layer_rules() -> Vec<(String, String)> {
        let named = |this: Entity, body: Vec<u8>| {
            (this.to_string(), blake3::hash(&body).to_hex().to_string())
        };
        let toggled = |layer: Option<&str>| {
            let rule = toggle(layer);
            named(rule.this(), rule.encode())
        };
        let employed = |head: Option<&str>, premise: Option<&str>, flag: Option<&str>| {
            let mut rule = employee("", serde_json::json!({ "integer:": 5 }));
            if let Some(layer) = head {
                rule["deduce"]["with"]["name"]["in"] = layer.into();
            }
            if let Some(layer) = premise {
                rule["when"][0]["assert"]["with"]["name"]["in"] = layer.into();
            }
            if let Some(layer) = flag {
                rule["unless"] = serde_json::json!([{
                    "assert": { "with": { "flag": {
                        "the": "org/flag", "as": "text:", "in": layer
                    } } },
                    "where": { "this": { "?": { "name": "this" } } }
                }]);
            }
            let rule = compile(rule);
            named(rule.this(), rule.encode())
        };
        vec![
            toggled(None),
            toggled(Some("control:")),
            toggled(Some("memory:")),
            employed(Some("memory:"), None, None),
            employed(None, Some("control:"), None),
            employed(Some("memory:"), Some("control:"), None),
            employed(None, None, Some("control:")),
        ]
    }

    /// A rule naming no variable layer keeps its entity and its body
    /// whatever way variable layers are spelled, so no change to how slots
    /// are spelled moves them unnoticed.
    ///
    /// The identities of all rules change between the previous release's
    /// body format (4, or 5 for a rule holding a pattern) and format 6, by
    /// design: format 6 stores a rule's head as a set of writes and its
    /// identity hashes those writes (see the CHANGELOG, `Compatibility and
    /// migration`). So these rules are pinned twice: [`CONSTANT_LAYERS`]
    /// as this release compiles and stores them, and
    /// [`CONSTANT_LAYERS_BEFORE`] as the previous release did.
    ///
    /// Only the first is asserted against what the code computes. This
    /// release cannot spell a rule's earlier identity: it decodes an
    /// earlier body but encodes in format 6 only, and the canonical
    /// spelling the earlier identity hashed (a concept's head) is gone.
    /// It needs no such spelling: `Branch::upgrade_rules` finds an earlier
    /// rule by reading every stored body under the entity it is stored
    /// under, decoding it and comparing that entity with the identity the
    /// rule has now, and reinstalls each that differs. The earlier values
    /// are what `rule_writes_migration_tests` lands, as the previous
    /// release stored these seven rules, and upgrades to [`CONSTANT_LAYERS`].
    #[dialog_common::test]
    fn it_keeps_the_entity_and_the_body_of_a_rule_naming_no_variable_layer() {
        let expected: Vec<(String, String)> = CONSTANT_LAYERS
            .iter()
            .map(|(entity, body)| (entity.to_string(), body.to_string()))
            .collect();
        let computed = constant_layer_rules();
        assert_eq!(computed, expected);
        for ((now, _), (before, _)) in computed.iter().zip(CONSTANT_LAYERS_BEFORE) {
            assert_ne!(now, before, "every identity moves in format 6");
        }
    }

    /// In the order of [`constant_layer_rules`], as this release (body
    /// format 6) compiles and stores them: captured at e3bd2fd1, and
    /// unchanged by its merge with 2667910a's spelling of slots.
    const CONSTANT_LAYERS: [(&str, &str); 7] = [
        (
            "rule:BVfbHob6udwR3jSSjAEQr2qXG8NitdXrgfFBmTzqbbo",
            "8d8ab01e56eeb8b29f7149a4dd7d42f011927a2a760efc2590eaa27278c80f90",
        ),
        (
            "rule:5bi791hrEnpLNnKBMAFLi8E87bmAbR2fgrMDEaeXs9Pt",
            "d79796a22fb4e2b60f49761666c421a70eb9f6c448a3acabdca6da883fc44f5e",
        ),
        (
            "rule:GkFVPrmtmrEEnqfTLTwNLgW6WCNREAeBxSWzQ4xZoFav",
            "c28dc8545e20c14c6ec8791c0761ef108d8421b34dd87a7cc487f59a45b7a27f",
        ),
        (
            "rule:GcNZJbDZxwDbQiZehaKW9PY2CH2jbwyRFhgpp8T4DKsA",
            "0695f26d471cad77510bb07499d74413bfbe8eab84b48ed09f86f6a8488f6241",
        ),
        (
            "rule:EurHuKg5UBYvxy5pBfzMxg9WDLDLW2dosjgJnT6FSfX4",
            "962b7f1632c84846c4172a232c7307440a875663b5cd1fa4631b4628ed8111db",
        ),
        (
            "rule:8Q8dmsAhy1jsqhyviSvKi9nZKF6UpPVT33TKPHu7vUZZ",
            "a98c0dc01e71ecf650e9ac9aabd37b7c22cfc0c5c6a86a87c10d873552eee923",
        ),
        (
            "rule:9tnnm2GvsBKDwtonk6Mn58qQGNAK9CFX85FBhn6THYm4",
            "c865c3d0b66d2bfd634e5472d3905eca3eefc20221ea09bd8a9a901a830c5f4b",
        ),
    ];

    /// In the order of [`constant_layer_rules`], as the previous release
    /// (body format 4) compiled and stored them: captured at 7c143bf5 and
    /// unchanged on 2667910a. The three toggles type their variables, and
    /// a stored rule names its types, so theirs are as named types store
    /// them.
    const CONSTANT_LAYERS_BEFORE: [(&str, &str); 7] = [
        (
            "rule:2YKQm1KqbAs9EwGoNHtyr1UQ9c5Ga9S6E1WCHR3uV1PR",
            "31ca8d177b4faf0740a9811ed141b97d8df62d344181b05fc77171324ea4febc",
        ),
        (
            "rule:CCqKfwFxDPYwMvvS77s6niSatVMwjzYUEeGR7QaytvEL",
            "4e255971cdb1d5d87689cd7da27ba3e21de993b4eead7521c1e1be16c2457fb3",
        ),
        (
            "rule:2jvX4mRKo5dbpP2Kw7FYyAfysfiVAzCEwv9UzECsAqRV",
            "0c0911e9a1967f6ae7b2710063c91163e8c19f48ea2d6fb15c90ab48a3a7cb36",
        ),
        (
            "rule:9tGe2vfVyNnpfzWEBzoFypdLKTgUcuCNmuUzhe3F9ST",
            "180bdb35d1806ac43c4891f1e8a45da543e1aa1086c0144a4fc019f63c61c352",
        ),
        (
            "rule:B5u54NwbwLpyZz9ZoekTApBc411PkGgm7F5Ky5QFFnWJ",
            "e21956f5b346b6c7dd1243ebc3db4ba25305e2b59ee88465607f6420f155fc58",
        ),
        (
            "rule:Gmg3oEP5aeTEhgy8iRF1CBwm4GAm4x344XJ1oL7zsUUU",
            "6614ec72c64ca8f993561e0891e9b5fe12955d241e0be186cc5e8064e1e21533",
        ),
        (
            "rule:FPbYYnJbqh72Xc4XajDVf5nHWdbfqAfq68GVHdBc63FP",
            "ed41a462a4a1989d9f4980a762918ab0e4a3105f46abb4dc847e8b93a6cc5199",
        ),
    ];

    /// A rule whose one premise reads `log/at` once for each of
    /// `fields`, each `(field, layer slot, the variable it binds)`,
    /// beside `ping` bound to `seen`. The head derives `seen`, and each
    /// of `heads`, `(variable, attribute)`.
    fn at_layers(fields: &[(&str, &str, Option<&str>)], heads: &[(&str, &str)]) -> DeductiveRule {
        let mut with = serde_json::Map::new();
        let mut bind = serde_json::Map::new();
        let mut deduce = serde_json::Map::new();
        with.insert(
            "ping".into(),
            serde_json::json!({ "the": "cmd/ping", "as": "entity:" }),
        );
        bind.insert(
            "this".into(),
            serde_json::json!({ "?": { "name": "this" } }),
        );
        bind.insert(
            "ping".into(),
            serde_json::json!({ "?": { "name": "seen" } }),
        );
        deduce.insert(
            "seen".into(),
            serde_json::json!({ "the": "log/seen", "as": "entity:" }),
        );
        for (field, slot, variable) in fields {
            with.insert(
                (*field).into(),
                serde_json::json!({
                    "the": "log/at", "as": "entity:", "in": { "?": { "name": slot } }
                }),
            );
            if let Some(variable) = variable {
                bind.insert(
                    (*field).into(),
                    serde_json::json!({ "?": { "name": variable } }),
                );
            }
        }
        for (variable, the) in heads {
            deduce.insert(
                (*variable).into(),
                serde_json::json!({ "the": the, "as": "entity:" }),
            );
        }
        compile(serde_json::json!({
            "deduce": { "with": deduce },
            "when": [{ "assert": { "with": with }, "where": bind }]
        }))
    }

    /// Every order of `items`.
    fn permutations<'a>(items: &[&'a str]) -> Vec<Vec<&'a str>> {
        if items.len() <= 1 {
            return vec![items.to_vec()];
        }
        let mut all = Vec::new();
        for (at, first) in items.iter().enumerate() {
            let mut rest = items.to_vec();
            rest.remove(at);
            for mut tail in permutations(&rest) {
                tail.insert(0, first);
                all.push(tail);
            }
        }
        all
    }

    /// One rule, however its premise's symmetric fields are named and
    /// whatever its slots and variables are called: `p` reading `?first`
    /// in `?a` and `q` reading `?second` in `?b` is `p` reading
    /// `?second` in `?b` and `q` reading `?first` in `?a`.
    #[dialog_common::test]
    fn it_identifies_a_rule_however_its_symmetric_fields_and_slots_are_named() {
        let swapped = |names: [&str; 2], slots: [&str; 2], values: [&str; 2]| {
            at_layers(
                &[
                    (names[0], slots[0], Some(values[0])),
                    (names[1], slots[1], Some(values[1])),
                ],
                &[(values[0], "log/x"), (values[1], "log/y")],
            )
        };
        let rule = swapped(["p", "q"], ["a", "b"], ["first", "second"]);
        let mut spellings = Vec::new();
        for names in permutations(&["p", "q"]) {
            for slots in [["a", "b"], ["b", "a"], ["z", "y"]] {
                for values in [["first", "second"], ["u", "v"]] {
                    spellings.push(swapped([names[0], names[1]], slots, values));
                }
            }
        }
        for spelling in &spellings {
            assert_eq!(spelling.this(), rule.this(), "one identity");
            assert_eq!(spelling.encode(), rule.encode(), "one body");
        }
        let shared = swapped(["p", "q"], ["a", "a"], ["first", "second"]);
        assert_ne!(shared.this(), rule.this(), "one slot for both, or one each");
        let renamed = swapped(["q", "p"], ["c", "c"], ["v", "u"]);
        assert_eq!(renamed.this(), shared.this());
        assert_eq!(renamed.encode(), shared.encode());
    }

    /// Fields alike in all but their slots: which fields share a slot is
    /// the rule, and which of them is named what, and what each slot is
    /// called, is not.
    #[dialog_common::test]
    fn it_identifies_a_partition_of_alike_fields_into_slots_by_its_shape() {
        let partitioned = |names: &[&str], slots: &[&str]| {
            let fields: Vec<(&str, &str, Option<&str>)> = names
                .iter()
                .zip(slots)
                .map(|(name, slot)| (*name, *slot, None))
                .collect();
            at_layers(&fields, &[])
        };
        let mut shapes = Vec::new();
        for slots in [
            ["a", "a", "a", "a"],
            ["a", "a", "b", "b"],
            ["a", "a", "a", "b"],
            ["a", "a", "b", "c"],
            ["a", "b", "c", "d"],
        ] {
            let rule = partitioned(&["p", "q", "r", "s"], &slots);
            for names in permutations(&["p", "q", "r", "s"]) {
                for renamed in [
                    slots,
                    slots.map(|slot| match slot {
                        "a" => "d",
                        "b" => "c",
                        "c" => "b",
                        _ => "a",
                    }),
                ] {
                    let spelling = partitioned(&names, &renamed);
                    assert_eq!(spelling.this(), rule.this(), "{names:?} {renamed:?}");
                    assert_eq!(spelling.encode(), rule.encode(), "{names:?} {renamed:?}");
                }
            }
            shapes.push(rule.this());
        }
        let distinct: BTreeSet<_> = shapes.iter().collect();
        assert_eq!(distinct.len(), shapes.len(), "each partition its own rule");
    }

    /// A slot bound to a blank, or to a variable nothing else reads, is a
    /// slot left unbound: one rule, one body.
    #[dialog_common::test]
    fn it_spells_a_slot_bound_to_nothing_read_as_unbound() {
        let bound = |binding: Option<serde_json::Value>| {
            let mut rule = serde_json::json!({
                "deduce": { "with": {
                    "seen": { "the": "log/seen", "as": "entity:" },
                    "heard": { "the": "log/heard", "as": "entity:" }
                } },
                "when": [{
                    "assert": { "with": {
                        "ping": { "the": "cmd/ping", "as": "entity:", "in": { "?": { "name": "a" } } },
                        "pong": { "the": "cmd/pong", "as": "entity:", "in": { "?": { "name": "b" } } }
                    } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "ping": { "?": { "name": "seen" } },
                        "pong": { "?": { "name": "heard" } }
                    }
                }]
            });
            if let Some(binding) = binding {
                rule["when"][0]["where"]["a"] = binding;
            }
            compile(rule)
        };
        let unbound = bound(None);
        for binding in [
            serde_json::json!({ "?": {} }),
            serde_json::json!({ "?": { "name": "lonely" } }),
        ] {
            let rule = bound(Some(binding.clone()));
            assert_eq!(rule.this(), unbound.this(), "{binding}");
            assert_eq!(rule.encode(), unbound.encode(), "{binding}");
        }
    }

    /// A rule deriving `log/out` from `?x`, whose one premise has the
    /// fields `with` (each named, its attribute, and the layer slot it
    /// reads in, if any) and binds `bind`.
    fn parameters(with: &[(&str, &str, Option<&str>)], bind: serde_json::Value) -> DeductiveRule {
        let mut fields = serde_json::Map::new();
        for (name, the, slot) in with {
            let mut field = serde_json::json!({ "the": the, "as": "entity:" });
            if let Some(slot) = slot {
                field["in"] = serde_json::json!({ "?": { "name": slot } });
            }
            fields.insert((*name).into(), field);
        }
        let mut bind = bind;
        bind["this"] = serde_json::json!({ "?": { "name": "this" } });
        compile(serde_json::json!({
            "deduce": { "with": { "x": { "the": "log/out", "as": "entity:" } } },
            "when": [{ "assert": { "with": fields }, "where": bind }]
        }))
    }

    fn var(name: &str) -> serde_json::Value {
        serde_json::json!({ "?": { "name": name } })
    }

    /// The body a rule stores reads back as the rule.
    fn round_trips(rule: &DeductiveRule) {
        let decoded = DeductiveRule::decode(&rule.encode()).expect("the body decodes");
        assert_eq!(decoded.this(), rule.this(), "the body is the rule");
        assert_eq!(decoded.encode(), rule.encode(), "the body writes itself");
    }

    /// A layer slot named like a field is a slot the premise leaves
    /// unbound: what it binds under the field's name is the field's value,
    /// as `main` runs it. Whatever the field is bound to (nothing, a blank,
    /// a variable used once, one the rule reads elsewhere, a constant), the
    /// rule is the one reading in a slot of its own left unbound, with the
    /// field bound alike. Only a slot bound to the field's variable joins
    /// the two, and that rule is another. The field's binding survives the
    /// stored body.
    #[dialog_common::test]
    fn it_reads_a_slot_named_like_a_field_as_a_slot_of_its_own() {
        fn fields(slot: &str) -> [(&str, &str, Option<&str>); 2] {
            [("at", "probe/at", None), ("v", "probe/v", Some(slot))]
        }
        for binding in [
            None,
            Some(serde_json::json!({ "?": {} })),
            Some(var("once")),
            Some(var("x")),
            Some(serde_json::json!("session:")),
        ] {
            let mut bind = serde_json::json!({ "v": var("x") });
            if let Some(binding) = &binding {
                bind["at"] = binding.clone();
            }
            let apart = parameters(&fields("s"), bind.clone());
            let named = parameters(&fields("at"), bind);
            assert_eq!(named.this(), apart.this(), "{binding:?}: any layer");
            assert_eq!(named.encode(), apart.encode(), "{binding:?}");
            round_trips(&named);
            round_trips(&apart);
        }
        let named = parameters(
            &fields("at"),
            serde_json::json!({ "at": var("x"), "v": var("x") }),
        );
        let joined = parameters(
            &fields("s"),
            serde_json::json!({ "at": var("x"), "s": var("x"), "v": var("x") }),
        );
        round_trips(&joined);
        assert_ne!(
            named.this(),
            joined.this(),
            "a slot named like a field, or bound to its variable"
        );
        let renamed = parameters(
            &[("f", "probe/at", None), ("w", "probe/v", Some("f"))],
            serde_json::json!({ "w": var("x") }),
        );
        let unbound = parameters(&fields("s"), serde_json::json!({ "v": var("x") }));
        assert_eq!(
            unbound.this(),
            renamed.this(),
            "the field and its reader renamed"
        );
        assert_eq!(unbound.encode(), renamed.encode());
    }

    /// Fields, slots and variables have names of their own: a slot named
    /// like a variable, a field named like a variable and a slot named as
    /// the canonical spelling names a field are each the rule they would
    /// be under any other name, in identity and in body.
    #[dialog_common::test]
    fn it_keeps_the_names_of_fields_slots_and_variables_apart() {
        let slotted = |slot: &str, field: &str, bound: &str| {
            parameters(
                &[(field, "probe/v", Some(slot)), ("w", "probe/w", None)],
                serde_json::json!({ field: var("x"), slot: var(bound), "w": var(bound) }),
            )
        };
        let plain = slotted("s", "v", "y");
        for (slot, field, bound) in [
            ("x", "v", "y"),
            ("s", "x", "y"),
            ("s", "v", "s"),
            ("#0", "v", "y"),
            ("#2", "#0", "y"),
            ("#1", "#0", "#1"),
        ] {
            let rule = slotted(slot, field, bound);
            assert_eq!(rule.this(), plain.this(), "{slot} {field} {bound}");
            assert_eq!(rule.encode(), plain.encode(), "{slot} {field} {bound}");
            round_trips(&rule);
        }
        let unbound = |slot: &str| {
            parameters(
                &[("v", "probe/v", Some(slot)), ("w", "probe/w", None)],
                serde_json::json!({ "v": var("x"), "w": var("y") }),
            )
        };
        for slot in ["x", "#0", "#1", "#2", "y"] {
            assert_eq!(unbound(slot).this(), unbound("s").this(), "{slot}");
            assert_eq!(unbound(slot).encode(), unbound("s").encode(), "{slot}");
        }
    }

    /// A rule whose premise has `count` fields nothing but their
    /// variables tells apart, which a second premise joins one for one,
    /// its variables named `?{prefix}{n}` in the order `order` gives.
    fn tied(count: usize, prefix: &str, order: impl Fn(usize) -> usize) -> DeductiveRule {
        let mut read = serde_json::Map::new();
        let mut join = serde_json::Map::new();
        let mut bind = serde_json::Map::new();
        let mut joined = serde_json::Map::new();
        for at in 0..count {
            read.insert(
                format!("f{at}"),
                serde_json::json!({ "the": "probe/v", "as": "entity:" }),
            );
            join.insert(
                format!("g{at}"),
                serde_json::json!({ "the": "probe/w", "as": "entity:" }),
            );
            let name = format!("{prefix}{}", order(at));
            bind.insert(format!("f{at}"), var(&name));
            joined.insert(format!("g{at}"), var(&name));
        }
        bind.insert("this".into(), var("this"));
        joined.insert("this".into(), var("x"));
        compile(serde_json::json!({
            "deduce": { "with": { "x": { "the": "log/out", "as": "entity:" } } },
            "when": [
                { "assert": { "with": read }, "where": bind },
                { "assert": { "with": join }, "where": joined }
            ]
        }))
    }

    /// Sixteen fields only their variables tell apart, joined by a second
    /// premise, are one rule however their variables are named, and
    /// naming them takes no search past the first of each class: every
    /// swap of two of them is a symmetry of the rule.
    #[dialog_common::test]
    fn it_names_many_tied_fields_alike_for_every_spelling() {
        let forward = tied(16, "a", |at| at);
        let backward = tied(16, "z", |at| 15 - at);
        let shuffled = tied(16, "m", |at| (at * 7) % 16);
        assert_eq!(forward.this(), backward.this());
        assert_eq!(forward.this(), shuffled.this());
        assert_eq!(forward.encode(), backward.encode());
        round_trips(&forward);
    }

    /// Four directed three-cycles nothing tells apart, beside a loop that
    /// binds the head: telling their variables apart takes 1944 leaves,
    /// but the cycles swap with each other and turn in place, and the
    /// search, which keeps the symmetries it finds, visits a few. The rule
    /// compiles, with one identity and one body however its cycles are
    /// listed and named. (The release before refused it at 1024 leaves.)
    #[dialog_common::test]
    fn it_names_alike_cycles_alike_for_every_spelling() {
        let cycles = |prefix: &str, order: &dyn Fn(usize) -> usize| {
            let edge = serde_json::json!({
                "from": { "the": "probe/from", "as": "entity:" },
                "to": { "the": "probe/to", "as": "entity:" }
            });
            let mut when = vec![serde_json::json!({
                "assert": { "with": edge },
                "where": { "this": var("this"), "from": var("x"), "to": var("x") }
            })];
            for at in (0..12).map(order) {
                let next = at / 3 * 3 + (at + 1) % 3;
                when.push(serde_json::json!({
                    "assert": { "with": edge },
                    "where": {
                        "this": var(&format!("{prefix}e{at}")),
                        "from": var(&format!("{prefix}v{at}")),
                        "to": var(&format!("{prefix}v{next}"))
                    }
                }));
            }
            compile(serde_json::json!({
                "deduce": { "with": { "x": { "the": "log/out", "as": "entity:" } } },
                "when": when
            }))
        };
        let given = cycles("a", &|at| at);
        for other in [
            cycles("z", &|at| 11 - at),
            cycles("m", &|at| (at * 5 + 7) % 12),
        ] {
            assert_eq!(given.this(), other.this());
            assert_eq!(given.encode(), other.encode());
        }
        round_trips(&given);
    }

    /// A premise over three fields of `p/c`, each `(name, bound to, read
    /// in the layer slot)`, beside one binding `x` to `p/a`.
    fn layered(fields: [(&str, &str, &str); 3], slots: &[(&str, &str)]) -> DeductiveRule {
        let mut with = serde_json::Map::new();
        let mut bind = serde_json::Map::new();
        for (name, bound, slot) in fields {
            with.insert(
                name.into(),
                serde_json::json!({ "the": "p/c", "in": var(slot) }),
            );
            bind.insert(name.into(), var(bound));
        }
        for (slot, bound) in slots {
            bind.insert((*slot).into(), var(bound));
        }
        bind.insert("this".into(), var("this"));
        compile(serde_json::json!({
            "deduce": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
            "when": [
                { "assert": { "with": with }, "where": bind },
                {
                    "assert": { "with": { "a": { "the": "p/a", "as": "entity:" } } },
                    "where": { "a": var("x"), "this": var("this") }
                }
            ]
        }))
    }

    /// Fields alike that read in slots named like each other, in a cycle,
    /// are one rule however they are named. A slot named like a field is
    /// one the premise leaves unbound, so the rule is the one reading each
    /// field in a slot of its own left unbound, and renaming the fields,
    /// the slots that name them kept, is the same rule.
    #[dialog_common::test]
    fn it_names_fields_reading_in_each_others_layers_alike() {
        let given = layered(
            [("f0", "x", "f1"), ("f1", "y", "f2"), ("f2", "y", "f0")],
            &[],
        );
        let spellings = [
            // Renamed throughout, the cycle turned around.
            layered(
                [("f0", "x", "f2"), ("f2", "y", "f1"), ("f1", "y", "f0")],
                &[],
            ),
            layered([("b", "x", "a"), ("a", "y", "c"), ("c", "y", "b")], &[]),
            // The fields renamed, the slots kept: still a field of `y` in a
            // `y` layer, another in an `x` one, and the `x` field in `y`.
            layered(
                [("f0", "x", "f1"), ("f2", "y", "f2"), ("f1", "y", "f0")],
                &[],
            ),
            // Each slot one of its own, left unbound.
            layered([("f0", "x", "s"), ("f1", "y", "t"), ("f2", "y", "u")], &[]),
        ];
        let joined = layered(
            [("f0", "x", "s"), ("f1", "y", "s"), ("f2", "y", "t")],
            &[("s", "y"), ("t", "x")],
        );
        assert_ne!(
            given.this(),
            joined.this(),
            "slots bound to the fields' variables read in their layers"
        );
        round_trips(&joined);
        for (at, spelled) in spellings.iter().enumerate() {
            assert_eq!(given.this(), spelled.this(), "spelling {at}");
            assert_eq!(given.encode(), spelled.encode(), "spelling {at}");
        }
        round_trips(&given);
    }

    /// `this` knows `count` people, each attending a school in one city,
    /// each school staffed by someone living there when `hops` is 3: alike
    /// branches of `hops` variables each. The branches are listed in the
    /// order `order` gives, their variables named under `prefix`.
    pub(crate) fn branches(
        count: usize,
        hops: usize,
        prefix: &str,
        order: impl Fn(usize) -> usize,
    ) -> DeductiveRule {
        let premise = |the: &str, this: serde_json::Value, is: serde_json::Value| {
            serde_json::json!({
                "assert": { "with": { "is": { "the": the, "as": "entity:" } } },
                "where": { "this": this, "is": is }
            })
        };
        let mut when = Vec::new();
        for at in (0..count).map(order) {
            let named = |part: &str| var(&format!("{prefix}{part}{at}"));
            when.push(premise("p/knows", var("this"), named("p")));
            when.push(premise("p/attends", named("p"), named("s")));
            if hops == 3 {
                when.push(premise("p/staffed", named("s"), named("t")));
                when.push(premise("p/lives", named("t"), var("city")));
            } else {
                when.push(premise("p/in", named("s"), var("city")));
            }
        }
        compile(serde_json::json!({
            "deduce": { "with": { "city": { "the": "log/city", "as": "entity:" } } },
            "when": when
        }))
    }

    /// A rule of alike branches, each a few variables swapped together,
    /// compiles, and has one identity and one body whichever order its
    /// branches are listed in and however its variables are named: the
    /// search tries one of branches that swap, not every order of them.
    #[dialog_common::test]
    fn it_names_alike_branches_alike_for_every_spelling() {
        for hops in [2, 3] {
            for count in [7, 10, 16] {
                let given = branches(count, hops, "a", |at| at);
                let reversed = branches(count, hops, "z", |at| count - 1 - at);
                let shuffled = branches(count, hops, "m", |at| (at * 3 + 5) % count);
                assert_eq!(given.this(), reversed.this(), "{count} of {hops}");
                assert_eq!(given.this(), shuffled.this(), "{count} of {hops}");
                assert_eq!(given.encode(), shuffled.encode(), "{count} of {hops}");
            }
        }
    }

    /// A head of two alike collection fields, each entry's key read from
    /// one premise and its value from another: crossed, each field's key
    /// beside the other field's value, or straight, beside its own. The
    /// key operands are named after their fields, so swapping two of them
    /// alone changes no name; only a swap of the fields with their keys
    /// is a symmetry, and the search, which takes its symmetries from
    /// leaves spelled alike, never skips a key's branch for the other's.
    /// Each rule is one identity however its premises are written, and
    /// the crossed rule is not the straight one.
    #[dialog_common::test]
    fn it_tells_key_operands_apart_by_the_fields_they_key() {
        let collected = |crossed: bool, reversed: bool, prefix: &str| {
            let entry = |key: &str, value: &str| {
                serde_json::json!({
                    "assert": { "with": { "e": { "the": "p/entry", "as": "entity:" } } },
                    "where": { "this": var(key), "e": var(value) }
                })
            };
            // The key is read as text: the key of an entry names the
            // attribute it is written under, and a rule binding it to any
            // other type is refused.
            let source = |key: &str, item: &str| {
                serde_json::json!({
                    "assert": { "with": {
                        "k": { "the": "p/key", "as": "text:" },
                        "v": { "the": "p/value", "as": "entity:" }
                    } },
                    "where": { "this": var("this"), "k": var(key), "v": var(item) }
                })
            };
            let (l, m) = (format!("{prefix}l"), format!("{prefix}m"));
            let mut when = vec![
                source("l/key", &l),
                source("m/key", &m),
                entry(&l, if crossed { "m" } else { "l" }),
                entry(&m, if crossed { "l" } else { "m" }),
            ];
            if reversed {
                when.reverse();
            }
            let field = serde_json::json!({
                "the": { "domain": "p.list", "keyed": "sequence" },
                "as": "entity:"
            });
            compile(serde_json::json!({
                "deduce": { "with": { "l": field, "m": field } },
                "when": when
            }))
        };
        let crossed = collected(true, false, "a");
        assert_eq!(crossed.this(), collected(true, true, "z").this());
        assert_eq!(crossed.encode(), collected(true, true, "z").encode());
        let straight = collected(false, false, "a");
        assert_eq!(straight.this(), collected(false, true, "z").this());
        assert_ne!(crossed.this(), straight.this());
        round_trips(&crossed);
    }

    /// A premise written twice is the premise once: a rule is the
    /// conjunction of its premises, and a conjunction does not change
    /// when one of its parts is repeated. Here the repeated premise is
    /// the one that links two head fields of one attribute, which no
    /// other part of the rule tells apart.
    #[dialog_common::test]
    fn it_names_a_rule_with_a_premise_written_twice_as_the_rule_with_it_once() {
        let field = |the: &str| serde_json::json!({ "the": the, "as": "entity:" });
        let linked = |copies: usize| {
            let mut when = vec![serde_json::json!({
                "assert": { "with": { "b": field("p/b") } },
                "where": { "this": var("this"), "b": var("this") }
            })];
            for _ in 0..copies {
                when.push(serde_json::json!({
                    "assert": { "with": { "c": field("p/c") } },
                    "where": { "this": var("b"), "c": var("a") }
                }));
            }
            // Of cardinality many: two writes of one attribute about one
            // entity under cardinality one conflict.
            let many = serde_json::json!({ "the": "h/x", "as": "entity:", "cardinality": "many" });
            compile(serde_json::json!({
                "deduce": { "with": { "a": many.clone(), "b": many } },
                "when": when
            }))
        };
        let once = linked(1);
        for copies in [2, 3] {
            let repeated = linked(copies);
            assert_eq!(once.this(), repeated.this(), "{copies} copies");
            assert_eq!(once.encode(), repeated.encode(), "{copies} copies");
        }
        round_trips(&once);
    }

    /// A premise repeated with its concept's field named otherwise, or
    /// with a variable it alone reads named otherwise, is the premise
    /// once all the same: neither name is part of what it matches.
    #[dialog_common::test]
    fn it_names_a_rule_with_a_premise_repeated_under_other_names_as_the_rule_with_it_once() {
        let field = |the: &str| serde_json::json!({ "the": the, "as": "entity:" });
        let rule = |repeats: &[(&str, &str)]| {
            let mut when = vec![serde_json::json!({
                "assert": { "with": { "c": field("p/c"), "k": field("p/k") } },
                "where": { "this": var("this"), "c": var("x"), "k": var("y") }
            })];
            for (name, other) in repeats {
                when.push(serde_json::json!({
                    "assert": { "with": { *name: field("p/c"), "k": field("p/k") } },
                    "where": { "this": var("this"), *name: var("x"), "k": var(other) }
                }));
            }
            compile(serde_json::json!({
                "deduce": { "with": { "x": field("h/x") } },
                "when": when
            }))
        };
        let once = rule(&[]);
        for repeats in [
            &[("c", "y")][..],
            &[("other", "y")][..],
            &[("c", "z")][..],
            &[("other", "z"), ("c", "w")][..],
        ] {
            let repeated = rule(repeats);
            assert_eq!(once.this(), repeated.this(), "{repeats:?}");
            assert_eq!(once.encode(), repeated.encode(), "{repeats:?}");
        }
        round_trips(&once);
    }

    /// Two writes about two entities, `?this` and `?x`: a head of no one
    /// subject, which no concept shows, so the rule is spelled as a set of
    /// writes rather than as a concept's head.
    fn two_entity_writes() -> serde_json::Value {
        serde_json::json!([
            {
                "attribute": { "the": "log/out", "as": "entity:" },
                "of": var("this"),
                "is": var("x")
            },
            {
                "attribute": { "the": "log/back", "as": "entity:" },
                "of": var("x"),
                "is": var("this")
            }
        ])
    }

    /// [`parameters`] with a head of [`two_entity_writes`].
    fn written_parameters(
        with: &[(&str, &str, Option<&str>)],
        bind: serde_json::Value,
    ) -> DeductiveRule {
        let mut fields = serde_json::Map::new();
        for (name, the, slot) in with {
            let mut field = serde_json::json!({ "the": the, "as": "entity:" });
            if let Some(slot) = slot {
                field["in"] = var(slot);
            }
            fields.insert((*name).into(), field);
        }
        let mut bind = bind;
        bind["this"] = var("this");
        let descriptor: DeduceDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": two_entity_writes(),
            "when": [{ "assert": { "with": fields }, "where": bind }]
        }))
        .expect("descriptor parses");
        descriptor.compile().expect("rule compiles")
    }

    /// A layer slot named like a field is a slot of its own in a rule
    /// whose head is a set of writes, as in one whose head is a concept's
    /// (see [`it_reads_a_slot_named_like_a_field_as_a_slot_of_its_own`]):
    /// whatever the field is bound to, the rule is the one reading in a
    /// slot of its own left unbound; only a slot bound to the field's
    /// variable joins the two.
    #[dialog_common::test]
    fn it_reads_a_slot_named_like_a_field_as_a_slot_of_its_own_under_a_set_of_writes() {
        fn fields(slot: &str) -> [(&str, &str, Option<&str>); 2] {
            [("at", "probe/at", None), ("v", "probe/v", Some(slot))]
        }
        for binding in [
            None,
            Some(serde_json::json!({ "?": {} })),
            Some(var("once")),
            Some(var("x")),
            Some(serde_json::json!("session:")),
        ] {
            let mut bind = serde_json::json!({ "v": var("x") });
            if let Some(binding) = &binding {
                bind["at"] = binding.clone();
            }
            let apart = written_parameters(&fields("s"), bind.clone());
            let named = written_parameters(&fields("at"), bind);
            assert_eq!(named.this(), apart.this(), "{binding:?}: any layer");
            assert_eq!(named.encode(), apart.encode(), "{binding:?}");
            round_trips(&named);
            round_trips(&apart);
        }
        let named = written_parameters(
            &fields("at"),
            serde_json::json!({ "at": var("y"), "v": var("x") }),
        );
        let joined = written_parameters(
            &fields("s"),
            serde_json::json!({ "at": var("y"), "s": var("y"), "v": var("x") }),
        );
        round_trips(&joined);
        assert_ne!(
            named.this(),
            joined.this(),
            "a slot named like a field, or bound to its variable"
        );
        let renamed = written_parameters(
            &[("f", "probe/at", None), ("w", "probe/v", Some("f"))],
            serde_json::json!({ "w": var("x") }),
        );
        let unbound = written_parameters(&fields("s"), serde_json::json!({ "v": var("x") }));
        assert_eq!(
            unbound.this(),
            renamed.this(),
            "the field and its reader renamed"
        );
        assert_eq!(unbound.encode(), renamed.encode());
    }

    /// A rule whose head is a set of writes, its body the alike cycles of
    /// [`it_names_alike_cycles_alike_for_every_spelling`], is named as one
    /// whose head is a concept's is: one identity and one body however its
    /// cycles are listed and named. (The release before refused both at
    /// 1024 leaves.)
    #[dialog_common::test]
    fn it_names_a_rule_of_writes_with_alike_cycles_alike_for_every_spelling() {
        let cycles = |prefix: &str, order: &dyn Fn(usize) -> usize| {
            let edge = serde_json::json!({
                "from": { "the": "probe/from", "as": "entity:" },
                "to": { "the": "probe/to", "as": "entity:" }
            });
            let mut when = vec![serde_json::json!({
                "assert": { "with": edge },
                "where": { "this": var("this"), "from": var("x"), "to": var("x") }
            })];
            for at in (0..12).map(order) {
                let next = at / 3 * 3 + (at + 1) % 3;
                when.push(serde_json::json!({
                    "assert": { "with": edge },
                    "where": {
                        "this": var(&format!("{prefix}e{at}")),
                        "from": var(&format!("{prefix}v{at}")),
                        "to": var(&format!("{prefix}v{next}"))
                    }
                }));
            }
            let descriptor: DeduceDescriptor = serde_json::from_value(serde_json::json!({
                "deduce": two_entity_writes(),
                "when": when
            }))
            .expect("descriptor parses");
            descriptor.compile().expect("rule compiles")
        };
        let given = cycles("a", &|at| at);
        for other in [
            cycles("z", &|at| 11 - at),
            cycles("m", &|at| (at * 5 + 7) % 12),
        ] {
            assert_eq!(given.this(), other.this());
            assert_eq!(given.encode(), other.encode());
        }
        round_trips(&given);
    }
}
