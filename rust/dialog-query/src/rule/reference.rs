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
//! the premise binds it to, a variable labelled like any other, or a blank
//! where the premise binds none. A field that names no layer is keyed as
//! it always was, so a rule naming none keeps its identity. An attribute
//! premise writes its layer in its wire form, under `in`, and so always
//! had it in its reference.

use std::collections::BTreeSet;
use std::{error, fmt};

use dialog_corpus::identity::{BOOLEAN, ENTITY, NUMBER, RECORD, SYMBOL, TEXT};
use merkle_reference::{Reference, Type};
use serde::Serialize;
use serde::ser::{self, SerializeMap as _};

use crate::attribute::The;
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::ConceptQuery;
use crate::constraint::Constraint;
use crate::identity::{NULL, RULE, field};
use crate::negation::Negation;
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
pub(crate) fn writes_rule(kind: &str, writes: &Writes, premises: &[Premise]) -> Option<Reference> {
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
            Some((field_reference(field, layer), text(name)))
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
            ("read", Type::MAP.map(head))
        }
        Shaped::Formula(cells) => ("formula", text(cells.formula().name())),
    };
    let parameters = shaped.parameters();
    let terms = parameters
        .iter()
        .map(|(name, term)| {
            let reference = match parameters.shape(name) {
                Some(pattern) => pattern_reference(pattern)?,
                None => term_reference(term)?,
            };
            Some((text(name), reference))
        })
        .collect::<Option<Vec<_>>>()?;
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
            let mut shape = vec![(text("list:"), parts(list.items())?)];
            if let Some(run) = list.run() {
                shape.push((text("run"), term_reference(run)?));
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
    for (_, field) in query.predicate.with().iter() {
        if let Some(slot) = field.descriptor().layer().and_then(Term::name) {
            named.insert(slot.to_string());
        }
    }
    let mut bindings = Vec::new();
    for (name, field) in query.predicate.with().iter() {
        named.insert(name.to_string());
        let layer = layer_reference(query, field)?;
        let key_operand = The::key_operand(name);
        let binding = if collections.contains(name) {
            named.insert(key_operand.clone());
            let mut entry = Vec::new();
            if let Some(the) = binding_reference(query, &key_operand)? {
                entry.push((text("the"), the));
            }
            if let Some(is) = binding_reference(query, name)? {
                entry.push((text("is"), is));
            }
            Type::MAP.map(entry)
        } else {
            match binding_reference(query, name)? {
                Some(binding) => binding,
                None if layer.is_some() => blank()?,
                None => continue,
            }
        };
        bindings.push((field_reference(field, layer), binding));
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

/// The layer `field` reads in, as a premise over it names it: a constant
/// layer as the entity it is, a variable layer as the term the premise
/// binds its slot to, or a blank where the premise binds none. `Some(None)`
/// when the field names no layer; `None` when the layer has no wire form.
fn layer_reference(
    query: &ConceptQuery,
    field: &ConceptFieldDescriptor,
) -> Option<Option<Reference>> {
    let Some(layer) = field.descriptor().layer() else {
        return Some(None);
    };
    let reference = match layer.name() {
        Some(slot) => match binding_reference(query, slot)? {
            Some(bound) => bound,
            None => blank()?,
        },
        None => wire_reference(layer)?,
    };
    Some(Some(reference))
}

/// A concept field, as a binding's key: its attribute's reference and its
/// options, which together say what the field reads, with the layer it
/// reads or writes in under `in` when it names one.
fn field_reference(field: &ConceptFieldDescriptor, layer: Option<Reference>) -> Reference {
    let mut options = Vec::new();
    if field.is_optional() {
        options.push((field::OPTIONAL, field::TRUE));
    }
    if let Some(target) = field.conforms() {
        options.push((field::CONFORMS, target.reference()));
    }
    if let Some(layer) = layer {
        options.push((field::IN, layer));
    }
    Type::LIST.list([field.descriptor().reference(), Type::MAP.map(options)])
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
                        .map(|(key, value)| (key.reference(), value.reference())),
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

/// A constant in its wire form, `{"<type entity>": payload}`, referenced as
/// the value it is, so it agrees with
/// [`Value::reference`](crate::Value::reference).
fn constant(tag: &str, payload: &Node) -> Option<Reference> {
    Some(match (tag, payload) {
        ("text:", Node::Text(value)) => TEXT.reference_of(value.as_bytes()),
        ("entity:", Node::Text(value)) => ENTITY.reference_of(value.as_bytes()),
        ("symbol:", Node::Text(value)) => SYMBOL.reference_of(value.as_bytes()),
        ("boolean:", Node::Bool(value)) => BOOLEAN.reference_of(&[u8::from(*value)]),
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
    use crate::rule::body::format_of;
    use crate::rule::{
        DeductiveRule, DeductiveRuleDescriptor, InductiveRule, InductiveRuleDescriptor,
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
}
