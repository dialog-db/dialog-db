//! What a document declares, as data another back end walks.
//!
//! [`check`](crate::check()) gives, beside what a document compiles to,
//! its declarations in the order written: each concept and command,
//! with the comment above it, its lines as written and the comment
//! above each, and the Dialog-DB descriptor a read of it compiles to.

use dialog_query::{AttributeDescriptor, ConceptDescriptor};

use crate::Error;
use crate::analyze::Analyzer;
use crate::syntax::{Parameters, Syntax};
use crate::written::{Segment, Span, Written};

/// One thing a document declares.
#[derive(Clone, Debug, PartialEq)]
pub enum Declaration {
    /// A concept and its defining lines.
    Concept(Concept),
    /// A claim, including one written using a macro.
    Claim(DeclaredClaim),
}

/// The original top-level form that produced a declaration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeclarationSource {
    /// Index of the form before macro expansion.
    pub index: usize,
    /// None when applied from trees: the written form is the caller's tree at `index`.
    pub span: Option<Span>,
}

impl DeclarationSource {
    pub(crate) fn new(index: usize, written: &Written) -> Self {
        Self {
            index,
            span: written.span(&[Segment::Item(index)]),
        }
    }
}

/// The claim as resolved and the attribute descriptor a read uses.
#[derive(Clone, Debug, PartialEq)]
pub struct DeclaredClaim {
    /// Its resolved name, type, cardinality, attribute and layer.
    pub claim: crate::phase::Claim,
    /// The claim as it is stored.
    pub stored: Box<crate::StoredClaim>,
    /// Where the author wrote this declaration.
    pub source: DeclarationSource,
    /// The comment above the written form.
    pub description: Option<String>,
    /// The descriptor Dialog-DB uses for its attribute.
    pub descriptor: AttributeDescriptor,
}

impl DeclaredClaim {
    pub(crate) fn new(
        claim: &crate::phase::Claim,
        at: usize,
        written: &Written,
    ) -> Result<Self, Error> {
        use crate::phase::{Relations, Type, core::Member, resolve};
        let value = Syntax::Variable("value".into());
        let value = match claim.value {
            Type::Keyed { .. } => Syntax::Map(vec![(Syntax::Variable("key".into()), value)]),
            _ => value,
        };
        // A positional collection is read by its starred name alone.
        let name = match claim.value.positional() && !claim.starred() {
            true => format!("{}*", claim.name),
            false => claim.name.clone(),
        };
        let read = Syntax::Application(
            Box::new(Syntax::Variable("subject".into())),
            Parameters {
                items: vec![crate::phase::keyword(&name), value],
                ..Default::default()
            },
        );
        let mut relations = Relations::new();
        relations.declare(claim.clone());
        let (mut fact, _) = resolve::fact(
            &Member::at(read, Vec::new()),
            &relations,
            resolve::Role::Read,
        )
        .map_err(|(_, error)| error)?;
        // A claim says no layer, and neither does its descriptor: a read
        // that names none reads the primary.
        if claim.layer.is_none() {
            fact.layer = Syntax::Blank;
        }
        let read = crate::primitive::read(&crate::phase::compile::engine_read(&fact)?)?;
        let [field] = read.fields.as_slice() else {
            return Err(Error::Refused(format!(
                "{} must resolve to one attribute",
                crate::phase::claim::spelled(&claim.form)
            )));
        };
        Ok(Self {
            stored: Box::new(crate::StoredClaim::of(claim)?),
            claim: claim.clone(),
            source: DeclarationSource::new(at, written),
            description: said(written, &[Segment::Item(at)]),
            descriptor: crate::compile::descriptor(field)?,
        })
    }
}

/// A concept, as declared.
#[derive(Clone, Debug, PartialEq)]
pub struct Concept {
    /// Where the author wrote this declaration.
    pub source: DeclarationSource,
    /// Its name.
    pub name: String,
    /// What the comment right above it says.
    pub description: Option<String>,
    /// The variable its head names the entity by, for a concept.
    pub entity: Option<String>,
    /// Its head's fields, by name, each with its variable.
    pub fields: Vec<(String, Syntax)>,
    /// Its lines, in the order written.
    pub lines: Vec<Line>,
    /// What a read of it compiles to: one descriptor a domain it reads.
    pub descriptors: Vec<ConceptDescriptor>,
}

/// One line of a concept: one attribute.
#[derive(Clone, Debug, PartialEq)]
pub struct Line {
    /// The attribute by its full name, as written: `xyz.todo/title`, or
    /// `xyz.example.notebook/?k` for every entry of a collection.
    pub attribute: String,
    /// What it is of: `of:`.
    pub of: Syntax,
    /// What it is: `is:`.
    pub is: Syntax,
    /// `as:`, as written: a type's label, or a variant's cases.
    pub kind: Option<Syntax>,
    /// The attribute's cardinality, `one` or `many`, as Dialog-DB reads
    /// it. A line of a concept or a command always writes
    /// `cardinality:`, so for one it is what was written. A concept
    /// written as a read of a domain, `(xyz.todo {:of ?t :text ?x})`, says none,
    /// and is `many`, since such a read takes every claim.
    /// None only where the line does not compile.
    pub cardinality: Option<String>,
    /// `optional: true`: a read binds the field present or absent, and a
    /// write may leave it out.
    pub optional: bool,
    /// `in:`, the layer: a label's name, `channel` for `:channel`, a
    /// variable as written, `?layer`, or `_` for every layer. `memory` where
    /// a read says none.
    pub layer: Option<String>,
    /// The key, where the line is over a collection.
    pub key: Option<Key>,
    /// What the comment right above the line says.
    pub description: Option<String>,
    /// The field the concept's head gives the line's value, `title` for
    /// `(rule (deduce (?t :todo/item {:title ?x})) (?t :todo/title ?x))`: the
    /// name a field goes by. None where the value is no head field.
    pub parameter_name: Option<String>,
    /// The attribute descriptor the line compiles to, as Dialog-DB reads
    /// it.
    pub descriptor: Option<AttributeDescriptor>,
}

/// The key of a line over a collection.
#[derive(Clone, Debug, PartialEq)]
pub struct Key {
    /// The key: a variable, or the name of one cell, `"N1"`.
    pub term: Syntax,
    /// What a key is, `by:`: `name` or `position`.
    pub by: String,
    /// The field name of the head field that holds the key, `key:` of
    /// `(notebook/blocks {:of ?n :key ?k :block ?b})`: the field whose variable
    /// stands in the line's attribute name. `None` where the key is a
    /// constant of the line itself.
    pub parameter_name: Option<String>,
}

/// What the comments right above the node at `path` say.
pub(crate) fn said(written: &Written, path: &[Segment]) -> Option<String> {
    crate::written::description(written.comments(path))
}

/// A concept written as a fact. Resolve each relation through the declarations
/// in force, using the same attribute descriptors as a read.
fn fact_concept(
    head: &Syntax,
    body: &[Syntax],
    at: usize,
    written: &Written,
    analyzer: &Analyzer,
) -> Result<Option<Concept>, Error> {
    use crate::phase::{self, core::Member, primitive::The};
    let Some((subject, relation, payload)) = phase::fact_parts(head) else {
        return Ok(None);
    };
    let Some(name) = relation.as_label() else {
        return Ok(None);
    };
    let fields = match &payload {
        Syntax::Map(entries) => entries
            .iter()
            .filter_map(|(key, value)| {
                phase::member(key).map(|key| (key.to_owned(), value.clone()))
            })
            .collect::<Vec<_>>(),
        _ => Vec::new(),
    };
    let mut lines = Vec::new();
    for (i, form) in body.iter().enumerate() {
        let description = said(written, &[Segment::Item(at), Segment::Item(i + 1)]);
        let parts = phase::read::several(form).unwrap_or_else(|| vec![form.clone()]);
        for part in parts {
            if !phase::is_fact(&part) {
                continue;
            }
            let Some((of, _, value)) = phase::fact_parts(&part) else {
                continue;
            };
            let read = phase::unmarked::premise(&part).unwrap_or(part.clone());
            let member = Member::at(read, Vec::new());
            let fact =
                phase::resolve::body(&member, analyzer.relations()).map_err(|(_, err)| err)?;
            let read = crate::primitive::read(&phase::compile::engine_read(&fact)?)?;
            // A read of one relation is one field; one that is not is no
            // line of this concept's metadata, and refuses nothing the
            // check accepted.
            let Some(field) = read.fields.first() else {
                continue;
            };
            // A field a read may find missing, `(option ?d)`, is the
            // variable it binds, the line `optional`: in the head
            // as in the premise.
            let bare = |term: &Syntax| phase::option(term).unwrap_or(term).clone();
            let parameter = |term: &Syntax| {
                fields
                    .iter()
                    .find(|(_, v)| bare(v) == *term && matches!(term, Syntax::Variable(_)))
                    .map(|(k, _)| k.clone())
            };
            let value = match (&fact.the, bare(&value)) {
                (The::Entry { .. }, Syntax::Map(entries)) if entries.len() == 1 => {
                    bare(&entries[0].1)
                }
                (_, other) => other,
            };
            let (attribute, key) = match &fact.the {
                The::Attribute(name) => (name.clone(), None),
                The::Entry { domain, key, by } => (
                    domain.clone(),
                    Some(Key {
                        term: key.clone(),
                        by: match by {
                            crate::primitive::Keyed::Name => "name",
                            crate::primitive::Keyed::Position => "position",
                        }
                        .into(),
                        parameter_name: parameter(key),
                    }),
                ),
                The::Variable(name) => (name.clone(), None),
            };
            let descriptor = crate::compile::descriptor(field)?;
            lines.push(Line {
                attribute,
                of: of.cloned().unwrap_or(Syntax::Blank),
                parameter_name: parameter(&value),
                is: value,
                kind: field.kind.as_deref().map(phase::keyword),
                cardinality: Some(
                    match descriptor.cardinality() {
                        dialog_query::Cardinality::One => "one",
                        dialog_query::Cardinality::Many => "many",
                    }
                    .into(),
                ),
                optional: field.optional,
                layer: match &fact.layer {
                    Syntax::Blank => Some("_".into()),
                    layer => Some(
                        layer
                            .as_label()
                            .map(str::to_owned)
                            .unwrap_or_else(|| layer.to_string()),
                    ),
                },
                key,
                description: description.clone(),
                descriptor: Some(descriptor),
            });
        }
    }
    let mut descriptors = Vec::new();
    for claim in analyzer.relations().settled(name) {
        let declared = DeclaredClaim::new(claim, at, written)?;
        let label = declared.descriptor.name().unwrap_or("entry").to_owned();
        descriptors.push(
            ConceptDescriptor::try_from(vec![(label, declared.descriptor)])
                .map_err(|err| Error::Refused(err.to_string()))?,
        );
    }
    Ok(Some(Concept {
        source: DeclarationSource::new(at, written),
        name: name.into(),
        description: said(written, &[Segment::Item(at)]),
        entity: match subject {
            Some(Syntax::Variable(var)) => Some(var.clone()),
            _ => None,
        },
        fields,
        lines,
        descriptors,
    }))
}

/// The concepts a `(rule (deduce head)… line…)` tree at `at` declares, one a
/// fact it concludes, with the descriptors a read of each compiles to through
/// `analyzer`.
pub(crate) fn concepts(
    tree: &Syntax,
    at: usize,
    written: &Written,
    analyzer: &Analyzer,
) -> Result<Vec<Concept>, Error> {
    let Some([head, body @ ..]) = tree.operand().map(|operand| operand.items.as_slice()) else {
        return Ok(Vec::new());
    };
    (crate::rule::conclusions(head).into_iter())
        .filter(|head| crate::phase::is_fact(head))
        .filter_map(|head| fact_concept(head, body, at, written, analyzer).transpose())
        .collect()
}
